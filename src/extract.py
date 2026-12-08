# ******************************************************************************
# MODULO: src/extract.py
# DESCRIPCION: Motor de extraccion de la Fase 1. Descarga archivos Parquet
#              originales a la capa raw/, inspecciona cada archivo con PySpark
#              de forma tolerante a fallos, aisla evidencia de archivos danados
#              en quarantine/, persiste la tabla Delta audit_file_inventory de
#              manera idempotente (MERGE) y genera el manifiesto JSON en audit/.
# ******************************************************************************

# ==============================================================================
# IMPORTACION DE LIBRERIAS Y SU FUNCION
# ==============================================================================
import json                               # Serializa los reportes de cuarentena y el manifiesto de corrida en formato JSON.
from pathlib import Path                  # Maneja rutas, creacion de directorios y busqueda recursiva de archivos en el Volume.
from typing import Any, Dict, List, Tuple # Anotaciones de tipos para documentar entradas y salidas de cada funcion.

import requests                           # Cliente HTTP para descargar los archivos Parquet desde NYC TLC y GitHub API.
from delta.tables import DeltaTable       # API oficial de Delta Lake en Databricks para ejecutar operaciones MERGE idempotentes.
from pyspark.sql import DataFrame, SparkSession  # Sesion principal de Spark y estructura distribuida DataFrame.
from pyspark.sql.types import (           # Tipos de datos explicitos de Spark para construir el esquema de audit_file_inventory
    DoubleType,                           # sin depender de inferencia automatica (técnica de optimizacion Spark).
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from requests.adapters import HTTPAdapter # Conecta la politica de reintentos a la sesion HTTP de requests.
from urllib3.util.retry import Retry      # Implementa reintentos automaticos con espera progresiva ante errores de red (429/5xx).

from src.utils import (                   # Reutiliza las herramientas comunes del pipeline definidas en src/utils.py.
    compute_schema_hash,
    get_logger,
    parse_file_metadata_from_path,
    utc_now,
)

# Logger propio del modulo de extraccion
logger = get_logger("src.extract")

# ******************************************************************************
# CONSTANTE: AUDIT_INVENTORY_SCHEMA
# QUE HACE: Define el esquema explicito de los 14 campos obligatorios de la
#           tabla audit_file_inventory. Usar esquema explicito evita inferencias
#           inconsistentes cuando hay campos nulos (por ejemplo en archivos corruptos).
# ******************************************************************************
AUDIT_INVENTORY_SCHEMA = StructType(
    [
        StructField("process_id", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("service_type", StringType(), False),
        StructField("file_name", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("file_size_mb", DoubleType(), False),
        StructField("partition_year", IntegerType(), True),
        StructField("partition_month", IntegerType(), True),
        StructField("read_status", StringType(), False),
        StructField("record_count", LongType(), True),
        StructField("column_count", IntegerType(), True),
        StructField("schema_hash", StringType(), True),
        StructField("error_message", StringType(), True),
        StructField("processed_at", TimestampType(), False),
    ]
)
# ******************************************************************************


# ******************************************************************************
# FUNCION: _build_http_session
# QUE HACE: Crea una sesion HTTP robusta con hasta 3 reintentos automaticos ante
#           fallos temporales del servidor (429, 500, 502, 503, 504), siguiendo
#           la plantilla de cliente HTTP de la carpeta METODOLOGIA.
# ******************************************************************************
def _build_http_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retries))
    return session
# ******************************************************************************


# ******************************************************************************
# FUNCION: ensure_lakehouse_directories
# QUE HACE: Crea dentro del Unity Catalog Volume las carpetas obligatorias de
#           todas las capas (raw, bronze, silver, gold, quarantine y audit),
#           incluyendo las subcarpetas de servicios en raw/. Es idempotente.
# ******************************************************************************
def ensure_lakehouse_directories(config: Dict[str, Any]) -> Dict[str, Path]:
    base = Path(config["databricks"]["volume_base_path"])
    dirs = {
        "raw": base / config["paths"]["raw"],
        "bronze": base / config["paths"]["bronze"],
        "silver": base / config["paths"]["silver"],
        "gold": base / config["paths"]["gold"],
        "quarantine": base / config["paths"]["quarantine"],
        "audit": base / config["paths"]["audit"],
    }
    for d in dirs.values():
        d.mkdir(parents=True, exist_ok=True)
    for sub in ["yellow", "green", "fhvhv", "bad_parquet"]:
        (dirs["raw"] / sub).mkdir(parents=True, exist_ok=True)
    return dirs
# ******************************************************************************


# ******************************************************************************
# FUNCION: _download_file
# QUE HACE: Descarga un archivo desde una URL por bloques (streaming de 1 MB)
#           para no saturar la memoria RAM. Si el archivo ya existe y pesa mas
#           de 0 bytes, lo omite para garantizar descargas idempotentes.
# ******************************************************************************
def _download_file(session: requests.Session, url: str, target_path: Path) -> bool:
    if target_path.exists() and target_path.stat().st_size > 0:
        logger.info("Ya existe (omitido): %s", target_path.name)
        return False

    target_path.parent.mkdir(parents=True, exist_ok=True)
    resp = session.get(url, stream=True, timeout=(10, 120))
    resp.raise_for_status()
    with target_path.open("wb") as f:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):
            if chunk:
                f.write(chunk)
    logger.info(
        "Descargado: %s (%.2f MB)",
        target_path.name,
        target_path.stat().st_size / 1048576.0,
    )
    return True
# ******************************************************************************


# ******************************************************************************
# FUNCION: download_raw_datasets
# QUE HACE: Descarga intactos en
#           data/raw/ los 11 archivos oficiales de NYC TLC (particionados por
#           year=YYYY/month=MM), los archivos corruptos desde GitHub API
#           (apache/parquet-testing/bad_data) y un archivo de 0 bytes.
# ******************************************************************************
def download_raw_datasets(config: Dict[str, Any]) -> Dict[str, int]:
    dirs = ensure_lakehouse_directories(config)
    raw_dir = dirs["raw"]
    session = _build_http_session()

    downloaded = 0
    skipped = 0

    # 1) Archivos oficiales NYC TLC
    base_url = config["extraction"]["nyc_tlc_base_url"].rstrip("/")
    for item in config["extraction"]["nyc_tlc_files"]:
        service = item["service"]
        year = item["year"]
        month = f"{int(item['month']):02d}"
        filename = item["filename"]

        url = f"{base_url}/{filename}"
        target = raw_dir / service / f"year={year}" / f"month={month}" / filename
        if _download_file(session, url, target):
            downloaded += 1
        else:
            skipped += 1

    # 2) Archivos problematicos de Apache Parquet Testing (bad_data/)
    pt_cfg = config["extraction"]["parquet_testing"]
    bad_dir = raw_dir / "bad_parquet"
    api_resp = session.get(pt_cfg["github_api_url"], timeout=(10, 30))
    api_resp.raise_for_status()
    entries = [
        e
        for e in api_resp.json()
        if e.get("type") == "file" and e.get("name", "").endswith(".parquet")
    ]
    for entry in entries[: pt_cfg["max_bad_files"]]:
        target = bad_dir / entry["name"]
        if _download_file(session, entry["download_url"], target):
            downloaded += 1
        else:
            skipped += 1

    # 3) Archivo vacio controlado (0 bytes)
    if pt_cfg.get("create_empty_test_file", False):
        empty_file = bad_dir / "empty_zero_bytes_test.parquet"
        if not empty_file.exists():
            empty_file.touch()
            logger.info("Creado archivo vacio de prueba: %s", empty_file.name)

    return {"downloaded": downloaded, "skipped": skipped}
# ******************************************************************************


# ******************************************************************************
# FUNCION: discover_raw_files
# QUE HACE: Recorre recursivamente la carpeta data/raw/ en modo solo lectura
#           y devuelve la lista ordenada de todos los archivos con
#           extension valida (.parquet) encontrados en el Volume.
# ******************************************************************************
def discover_raw_files(config: Dict[str, Any]) -> List[Path]:
    raw_dir = Path(config["databricks"]["volume_base_path"]) / config["paths"]["raw"]
    valid_exts = set(config["extraction"]["valid_extensions"])
    files = sorted(
        p for p in raw_dir.rglob("*") if p.is_file() and p.suffix.lower() in valid_exts
    )
    logger.info("Archivos descubiertos en raw/: %d", len(files))
    return files
# ******************************************************************************


# ******************************************************************************
# FUNCION: inspect_single_file
# QUE HACE: Cumple las Actividades 3, 5, 6, 7 y 8 de la Fase 1. Lee UN archivo
#           Parquet individualmente con Spark dentro de try/except:
#           - Aplica Regla E02 si pesa 0 bytes (EMPTY_FILE).
#           - Aplica Regla E03 si Spark lanza excepcion (CORRUPT_OR_UNREADABLE).
#           - Aplica Regla E04 si tiene 0 registros (EMPTY_FILE).
#           - Aplica Regla E05 calculando schema_hash (SHA-256).
#           Devuelve el registro de inventario (14 campos) y, si hubo fallo,
#           un diccionario de evidencia para quarantine/.
# Analiza cada archivo individual (.parquet) para detectar errores en cada archivo, uno por uno y registrarlos
# en la tabla audit_file_inventory.
# ******************************************************************************
def inspect_single_file(
    spark: SparkSession, file_path: Path, process_id: str
) -> Tuple[Dict[str, Any], Dict[str, Any] | None]:
    path_str = str(file_path)
    size_bytes = file_path.stat().st_size
    size_mb = round(size_bytes / (1024.0 * 1024.0), 4)
    source_system, service_type, part_year, part_month = parse_file_metadata_from_path(
        path_str
    )
    now_utc = utc_now()

    record: Dict[str, Any] = {
        "process_id": process_id,
        "source_system": source_system,
        "service_type": service_type,
        "file_name": file_path.name,
        "file_path": path_str,
        "file_size_mb": size_mb,
        "partition_year": part_year,
        "partition_month": part_month,
        "read_status": "OK",
        "record_count": None,
        "column_count": None,
        "schema_hash": None,
        "error_message": None,
        "processed_at": now_utc,
    }
    quarantine_entry = None

    # Regla E02: archivo fisicamente vacio (0 bytes)
    if size_bytes == 0:
        record["read_status"] = "EMPTY_FILE"
        record["record_count"] = 0
        record["error_message"] = "Archivo de 0 bytes (sin footer Parquet)."
        quarantine_entry = {
            "process_id": process_id,
            "file_name": file_path.name,
            "file_path": path_str,
            "stage": "Fase 1 - Extraccion",
            "reason": "EMPTY_FILE (Regla E02)",
            "exception": record["error_message"],
            "processed_at": now_utc.isoformat(),
            "recommended_action": "Solicitar reenvio del archivo al origen; no incluir en Bronze.",
        }
        return record, quarantine_entry

    # Reglas E03, E04 y E05: lectura individual controlada con PySpark
    try:
        df = spark.read.parquet(path_str)
        col_count = len(df.columns)
        schema_hash = compute_schema_hash(df.schema)
        row_count = df.count()

        # Se lee al menos 1 fila real para forzar decodificacion y detectar corrupcion interna
        if row_count > 0:
            df.limit(1).collect()

        record["column_count"] = col_count
        record["schema_hash"] = schema_hash
        record["record_count"] = int(row_count)

        if row_count == 0:
            record["read_status"] = "EMPTY_FILE"
            record["error_message"] = "Parquet legible con 0 registros (Regla E04)."
            quarantine_entry = {
                "process_id": process_id,
                "file_name": file_path.name,
                "file_path": path_str,
                "stage": "Fase 1 - Extraccion",
                "reason": "EMPTY_FILE (0 filas - Regla E04)",
                "exception": record["error_message"],
                "processed_at": now_utc.isoformat(),
                "recommended_action": "Validar con el proveedor si el periodo no tuvo viajes.",
            }
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {str(exc)[:500]}"
        record["read_status"] = "CORRUPT_OR_UNREADABLE"
        record["error_message"] = err_msg
        quarantine_entry = {
            "process_id": process_id,
            "file_name": file_path.name,
            "file_path": path_str,
            "stage": "Fase 1 - Extraccion",
            "reason": "CORRUPT_OR_UNREADABLE (Regla E03)",
            "exception": err_msg,
            "processed_at": now_utc.isoformat(),
            "recommended_action": "Aislar en cuarentena y clasificar formalmente en Fase 3.",
        }
        logger.warning("Archivo aislado (%s): %s", record["read_status"], file_path.name)

    return record, quarantine_entry
# ******************************************************************************


# ******************************************************************************
# FUNCION: save_inventory_idempotent
# QUE HACE: Convierte los resultados en un
#           DataFrame Spark con esquema explicito y lo guarda en la tabla Delta
#           workspace.nyc_taxi_etl.audit_file_inventory. Si la tabla ya existe,
#           usa Delta MERGE por file_path para actualizar sin duplicar filas.
# Permite la ejecucion del pipeline más de una vez sobre los mismo archivos y evita
# la duplicación de registros (idempotencia), si uno de los archivos registrados es
# actualizado solo cambia los registros en especifico que se cambiaron: ejm: process_id y processed_at.
# ******************************************************************************
def save_inventory_idempotent(
    spark: SparkSession, records: List[Dict[str, Any]], config: Dict[str, Any]
) -> DataFrame:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    table = config["tables"]["audit_file_inventory"]
    full_table = f"{catalog}.{schema}.{table}"

    df_new = spark.createDataFrame(records, schema=AUDIT_INVENTORY_SCHEMA)

    if not spark.catalog.tableExists(full_table):
        df_new.write.format("delta").mode("overwrite").saveAsTable(full_table)
        logger.info("Tabla Delta creada: %s (%d filas)", full_table, df_new.count())
    else:
        delta_tbl = DeltaTable.forName(spark, full_table)
        (
            delta_tbl.alias("target")
            .merge(df_new.alias("source"), "target.file_path = source.file_path")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Delta MERGE idempotente completado sobre: %s", full_table)

    return spark.table(full_table)
# ******************************************************************************


# ******************************************************************************
# FUNCION: write_quarantine_and_manifest
# QUE HACE: Persiste en disco (Volume) dos evidencias de observabilidad exigidas
#           por la metodologia:
#           1) Reporte JSON de archivos fallidos en data/quarantine/extract_errors/.
#           2) Manifiesto JSON de la corrida en data/audit/run_manifest_<id>.json
#              con conteos conciliados (total = ok + empty + corrupt).
# ******************************************************************************
def write_quarantine_and_manifest(
    config: Dict[str, Any],
    process_id: str,
    records: List[Dict[str, Any]],
    quarantine_entries: List[Dict[str, Any]],
) -> Dict[str, Any]:
    dirs = ensure_lakehouse_directories(config)

    quarantine_file = dirs["quarantine"] / f"extract_errors_{process_id}.json"
    quarantine_file.write_text(
        json.dumps(quarantine_entries, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    ok_count = sum(1 for r in records if r["read_status"] == "OK")
    empty_count = sum(1 for r in records if r["read_status"] == "EMPTY_FILE")
    corrupt_count = sum(
        1 for r in records if r["read_status"] == "CORRUPT_OR_UNREADABLE"
    )

    manifest = {
        "process_id": process_id,
        "executed_utc": utc_now().isoformat(),
        "total_files_discovered": len(records),
        "files_ok": ok_count,
        "files_empty": empty_count,
        "files_corrupt_or_unreadable": corrupt_count,
        "quarantine_report_path": str(quarantine_file),
    }

    manifest_file = dirs["audit"] / f"run_manifest_{process_id}.json"
    manifest_file.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    logger.info("Manifiesto guardado en: %s", manifest_file)
    return manifest
# ******************************************************************************


# ******************************************************************************
# FUNCION: run_phase1_extraction
# QUE HACE: Funcion orquestadora principal de la Fase 1. Es el unico punto de
#           entrada que llama el notebook 01_extraccion.ipynb para ejecutar en
#           orden: descarga -> descubrimiento -> inspeccion individual ->
#           guardado Delta idempotente -> cuarentena y manifiesto.
# ******************************************************************************
def run_phase1_extraction(
       spark: SparkSession, config: Dict[str, Any], process_id: str
) -> Tuple[DataFrame, Dict[str, Any]]:
    if config["extraction"].get("download_from_internet", False):
        download_stats = download_raw_datasets(config)
    else:
        ensure_lakehouse_directories(config)
        download_stats = {"downloaded": 0, "skipped": 0, "mode": "preloaded_in_volume"}
        logger.info("Modo sin descarga remota: leyendo archivos precargados en raw/.")

    raw_files = discover_raw_files(config)

    inventory_records: List[Dict[str, Any]] = []
    quarantine_entries: List[Dict[str, Any]] = []

    for fpath in raw_files:
        rec, q_entry = inspect_single_file(spark, fpath, process_id)
        inventory_records.append(rec)
        if q_entry is not None:
            quarantine_entries.append(q_entry)

    df_inventory = save_inventory_idempotent(spark, inventory_records, config)
    manifest = write_quarantine_and_manifest(
        config, process_id, inventory_records, quarantine_entries
    )
    manifest["download_stats"] = download_stats
    return df_inventory, manifest
# ******************************************************************************