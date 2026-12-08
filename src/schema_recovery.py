# ******************************************************************************
# MODULO: src/schema_recovery.py
# DESCRIPCION: Motor de la Fase 2 (Diagnostico y Reconstruccion de Parquet).
#              Compara el esquema real de cada archivo contra los contratos JSON
#              en metadata/, documenta diferencias estructurales en la tabla
#              Delta audit_schema_diagnosis, aisla archivos no recuperables en
#              data/quarantine/ y reconstruye la capa Bronze unificada (23 campos
#              canonicos) en bronze_trips_reconstructed.
# ******************************************************************************

# ==============================================================================
# IMPORTACION DE LIBRERIAS Y SU FUNCION
# ==============================================================================
import json                               # Lee los contratos JSON de metadata/ y serializa listas/reportes de cuarentena.
from functools import reduce              # Combina multiples DataFrames reconstruidos (yellow, green, fhvhv) en uno solo.
from pathlib import Path                  # Maneja rutas de archivos JSON en metadata/ y salidas en el Volume.
from typing import Any, Dict, List, Tuple # Anotaciones de tipo para documentar entradas y salidas de cada funcion.

from delta.tables import DeltaTable       # Ejecuta operaciones Delta MERGE idempotentes sobre audit_schema_diagnosis.
from pyspark.sql import DataFrame, SparkSession  # Sesion de Spark y DataFrames distribuidos (100% PySpark, sin Pandas).
from pyspark.sql import functions as F    # Expresiones distribuidas de Spark (lit, expr, coalesce, sha2, concat_ws).
from pyspark.sql.types import (           # Tipos explicitos de Spark para definir el esquema de audit_schema_diagnosis.
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.utils import get_logger, utc_now # Reutiliza el logger estructurado y la hora UTC de src/utils.py.

# Logger propio del modulo de diagnostico y reconstruccion
logger = get_logger("src.schema_recovery")

# ******************************************************************************
# CONSTANTE: DIAGNOSIS_SCHEMA
# QUE HACE: Define el esquema explicito de la tabla Delta audit_schema_diagnosis
#           (1 fila por archivo evaluado), registrando columnas faltantes,
#           columnas adicionales, tipos incompatibles, decision de recuperacion
#           y motivo tecnico de exclusion si aplica.
# ******************************************************************************
DIAGNOSIS_SCHEMA = StructType(
    [
        StructField("process_id", StringType(), False),
        StructField("service_type", StringType(), False),
        StructField("file_name", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("partition_year", IntegerType(), True),
        StructField("partition_month", IntegerType(), True),
        StructField("read_status", StringType(), False),
        StructField("is_recoverable", BooleanType(), False),
        StructField("diagnosis_status", StringType(), False),
        StructField("missing_columns", StringType(), True),
        StructField("extra_columns", StringType(), True),
        StructField("type_mismatches", StringType(), True),
        StructField("exclusion_reason", StringType(), True),
        StructField("diagnosed_at", TimestampType(), False),
    ]
)
# ******************************************************************************


# ******************************************************************************
# FUNCION: load_metadata_contracts
# QUE HACE: Carga en memoria los 4 archivos JSON de metadata/: los 3 esquemas
#           esperados por servicio (yellow, green, fhvhv) y el contrato del
#           esquema canonico unificado (canonical_schema_trips.json).
# ******************************************************************************
def load_metadata_contracts(repo_root: str | Path) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    meta_dir = Path(repo_root) / "metadata"

    expected_by_service: Dict[str, Any] = {}
    for svc in ["yellow", "green", "fhvhv"]:
        path = meta_dir / f"expected_schema_{svc}.json"
        if not path.exists():
            raise FileNotFoundError(f"Falta contrato de metadatos: {path}")
        expected_by_service[svc] = json.loads(path.read_text(encoding="utf-8"))

    canonical_path = meta_dir / "canonical_schema_trips.json"
    if not canonical_path.exists():
        raise FileNotFoundError(f"Falta contrato canonico: {canonical_path}")
    canonical_contract = json.loads(canonical_path.read_text(encoding="utf-8"))

    logger.info("Contratos JSON cargados correctamente desde: %s", meta_dir)
    return expected_by_service, canonical_contract
# ******************************************************************************


# ******************************************************************************
# FUNCION: diagnose_single_file_schema
# QUE HACE: Cumple las Actividades 1, 2, 3, 4, 10 y 11 de la Fase 2 (Reglas D01
#           y D06). Compara el esquema real de un archivo Parquet contra el
#           esquema esperado de su servicio, detectando columnas faltantes,
#           columnas adicionales, tipos incompatibles y determinando si el
#           archivo es recuperable o debe enviarse a cuarentena con motivo.
# ******************************************************************************
def diagnose_single_file_schema(
    spark: SparkSession,
    inv_row: Dict[str, Any],
    expected_by_service: Dict[str, Any],
    process_id: str,
) -> Tuple[Dict[str, Any], Dict[str, Any] | None]:
    now_utc = utc_now()
    svc = inv_row["service_type"]
    file_path = inv_row["file_path"]
    file_name = inv_row["file_name"]
    read_status = inv_row["read_status"]

    diag: Dict[str, Any] = {
        "process_id": process_id,
        "service_type": svc,
        "file_name": file_name,
        "file_path": file_path,
        "partition_year": inv_row["partition_year"],
        "partition_month": inv_row["partition_month"],
        "read_status": read_status,
        "is_recoverable": False,
        "diagnosis_status": "EXCLUDED_NOT_RECOVERABLE",
        "missing_columns": None,
        "extra_columns": None,
        "type_mismatches": None,
        "exclusion_reason": None,
        "diagnosed_at": now_utc,
    }

    # Caso 1: archivo ya marcado como vacio o corrupto en Fase 1 (Regla D06)
    if read_status != "OK" or svc not in expected_by_service:
        reason = (
            inv_row.get("error_message")
            or f"Archivo excluido por read_status={read_status} o servicio no soportado ({svc})."
        )
        diag["exclusion_reason"] = reason
        quarantine_entry = {
            "process_id": process_id,
            "file_name": file_name,
            "file_path": file_path,
            "stage": "Fase 2 - Diagnostico de Esquema",
            "reason": "NOT_RECOVERABLE_FROM_PHASE1",
            "exception": reason,
            "processed_at": now_utc.isoformat(),
            "recommended_action": "Mantener aislado en cuarentena; no reconstruir en Bronze.",
        }
        return diag, quarantine_entry

    # Caso 2: archivo legible -> comparar esquema real vs esquema esperado (Regla D01)
    expected_cfg = expected_by_service[svc]
    expected_cols: Dict[str, str] = expected_cfg["columns"]
    critical_cols: List[str] = expected_cfg["critical_columns"]

    df_sample = spark.read.parquet(file_path)
    actual_cols = {f.name: f.dataType.simpleString() for f in df_sample.schema.fields}
    actual_lower = {k.lower(): (k, v) for k, v in actual_cols.items()}
    expected_lower = {k.lower(): (k, v) for k, v in expected_cols.items()}

    missing: List[str] = []
    extra: List[str] = []
    mismatches: List[str] = []

    # Detectar columnas faltantes y tipos incompatibles (Actividades 2 y 4)
    for exp_low, (exp_name, exp_type) in expected_lower.items():
        if exp_low not in actual_lower:
            missing.append(exp_name)
        else:
            act_name, act_type = actual_lower[exp_low]
            if act_name != exp_name:
                mismatches.append(f"CASE_DIFF:{act_name}->{exp_name}")
            if act_type != exp_type:
                mismatches.append(f"{act_name}:{act_type}!=expected({exp_type})")

    # Detectar columnas adicionales no documentadas (Actividad 3)
    for act_low, (act_name, _) in actual_lower.items():
        if act_low not in expected_lower:
            extra.append(act_name)

    # Verificar si faltan columnas criticas que impidan la reconstruccion
    missing_critical = [c for c in critical_cols if c.lower() not in actual_lower]

    diag["missing_columns"] = json.dumps(missing, ensure_ascii=False)
    diag["extra_columns"] = json.dumps(extra, ensure_ascii=False)
    diag["type_mismatches"] = json.dumps(mismatches, ensure_ascii=False)

    if missing_critical:
        reason = f"Faltan columnas criticas obligatorias: {missing_critical}"
        diag["is_recoverable"] = False
        diag["diagnosis_status"] = "EXCLUDED_MISSING_CRITICAL"
        diag["exclusion_reason"] = reason
        quarantine_entry = {
            "process_id": process_id,
            "file_name": file_name,
            "file_path": file_path,
            "stage": "Fase 2 - Diagnostico de Esquema",
            "reason": "MISSING_CRITICAL_COLUMNS (Regla D06)",
            "exception": reason,
            "processed_at": now_utc.isoformat(),
            "recommended_action": "Revisar contrato del proveedor; faltan fechas o tarifa base.",
        }
        return diag, quarantine_entry

    # Archivo recuperable: clasificar si coincide exacto o requiere reconstruccion
    diag["is_recoverable"] = True
    if not missing and not extra and not mismatches:
        diag["diagnosis_status"] = "EXACT_MATCH"
    else:
        diag["diagnosis_status"] = "RECOVERABLE_WITH_RECONSTRUCTION"

    return diag, None
# ******************************************************************************


# ******************************************************************************
# FUNCION: reconstruct_file_to_canonical
# QUE HACE: Cumple las Actividades 5, 6, 7, 8 y 9 de la Fase 2 (Reglas D02, D03,
#           D04 y D05). Lee un archivo Parquet recuperable con lectura selectiva
#           de columnas, homologa nombres segun canonical_schema_trips.json,
#           deriva total_amount en FHVHV, inyecta nulos controlados para columnas
#           ausentes, convierte tipos de forma segura con try_cast y genera los
#           23 campos canonicos exactos (incluyendo trip_id SHA-256).
# ******************************************************************************
def reconstruct_file_to_canonical(
    spark: SparkSession,
    inv_row: Dict[str, Any],
    canonical_contract: Dict[str, Any],
) -> DataFrame:
    svc = inv_row["service_type"]
    file_path = inv_row["file_path"]
    file_name = inv_row["file_name"]
    part_year = int(inv_row["partition_year"])
    part_month = int(inv_row["partition_month"])

    df_raw = spark.read.parquet(file_path)

    # Mapa insensible a mayusculas (Regla D02: resuelve Airport_fee vs airport_fee)
    actual_lower_map = {c.lower(): c for c in df_raw.columns}
    svc_map: Dict[str, List[str]] = canonical_contract["homologation_map"][svc]
    canonical_defs: List[Dict[str, Any]] = canonical_contract["canonical_columns"]

    # Lectura selectiva de columnas (optimizacion Spark): proyectamos solo lo necesario
    select_exprs = []
    ingestion_ts = utc_now()

    for col_def in canonical_defs:
        c_name = col_def["name"]
        c_type = col_def["type"]

        # Columnas de trazabilidad y particion (enriquecidas desde metadatos)
        if c_name == "trip_id":
            continue  # Se calcula al final con los campos ya homologados
        elif c_name == "service_type":
            select_exprs.append(F.lit(svc).cast("string").alias("service_type"))
        elif c_name == "year":
            select_exprs.append(F.lit(part_year).cast("int").alias("year"))
        elif c_name == "month":
            select_exprs.append(F.lit(part_month).cast("int").alias("month"))
        elif c_name == "source_file":
            select_exprs.append(F.lit(file_name).cast("string").alias("source_file"))
        elif c_name == "ingestion_timestamp":
            select_exprs.append(F.lit(ingestion_ts).cast("timestamp").alias("ingestion_timestamp"))
        elif c_name == "quality_status":
            select_exprs.append(F.lit("PENDING_VALIDATION").cast("string").alias("quality_status"))
        else:
            candidates = svc_map.get(c_name, [])

            # Regla D03: calculo derivado obligatorio de total_amount para FHVHV
            if candidates == ["__DERIVED_FHVHV_TOTAL__"]:
                fare_col = actual_lower_map.get("base_passenger_fare")
                tolls_col = actual_lower_map.get("tolls")
                tax_col = actual_lower_map.get("sales_tax")

                fare_expr = (
                    F.coalesce(F.expr(f"try_cast(`{fare_col}` AS double)"), F.lit(0.0))
                    if fare_col
                    else F.lit(0.0)
                )
                tolls_expr = (
                    F.coalesce(F.expr(f"try_cast(`{tolls_col}` AS double)"), F.lit(0.0))
                    if tolls_col
                    else F.lit(0.0)
                )
                tax_expr = (
                    F.coalesce(F.expr(f"try_cast(`{tax_col}` AS double)"), F.lit(0.0))
                    if tax_col
                    else F.lit(0.0)
                )
                select_exprs.append((fare_expr + tolls_expr + tax_expr).cast("double").alias("total_amount"))
                continue

            # Buscar primera columna equivalente existente (Regla D02)
            matched_col = None
            for cand in candidates:
                if cand.lower() in actual_lower_map:
                    matched_col = actual_lower_map[cand.lower()]
                    break

            if matched_col is not None:
                # Regla D05: casteo seguro con try_cast para tolerar tipos incompatibles
                select_exprs.append(
                    F.expr(f"try_cast(`{matched_col}` AS {c_type})").alias(c_name)
                )
            else:
                # Regla D04: columna ausente -> NULL controlado (ausencia != cero)
                select_exprs.append(F.lit(None).cast(c_type).alias(c_name))

    df_homologated = df_raw.select(*select_exprs)

    # Generar trip_id deterministico (SHA-256) y ordenar exactamente las 23 columnas canonicas
    df_with_id = df_homologated.withColumn(
        "trip_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("service_type"),
                F.col("source_file"),
                F.coalesce(F.col("vendor_id"), F.lit("")),
                F.coalesce(F.col("pickup_datetime").cast("string"), F.lit("")),
                F.coalesce(F.col("dropoff_datetime").cast("string"), F.lit("")),
                F.coalesce(F.col("pickup_location_id").cast("string"), F.lit("")),
                F.coalesce(F.col("dropoff_location_id").cast("string"), F.lit("")),
                F.coalesce(F.col("fare_amount").cast("string"), F.lit("")),
                F.coalesce(F.col("total_amount").cast("string"), F.lit("")),
            ),
            256,
        ),
    )

    ordered_cols = [c["name"] for c in canonical_defs]
    return df_with_id.select(*ordered_cols)
# ******************************************************************************


# ******************************************************************************
# FUNCION: save_diagnosis_idempotent
# QUE HACE: Persiste la tabla Delta workspace.nyc_taxi_etl.audit_schema_diagnosis
#           usando Delta MERGE por file_path para garantizar cero duplicados al
#           re-ejecutar la Fase 2.
# ******************************************************************************
def save_diagnosis_idempotent(
    spark: SparkSession, diagnosis_records: List[Dict[str, Any]], config: Dict[str, Any]
) -> DataFrame:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    table = config["tables"]["audit_schema_diagnosis"]
    full_table = f"{catalog}.{schema}.{table}"

    df_new = spark.createDataFrame(diagnosis_records, schema=DIAGNOSIS_SCHEMA)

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
# FUNCION: run_phase2_diagnosis_and_recovery
# QUE HACE: Orquestador principal de la Fase 2. Lee audit_file_inventory,
#           diagnostica cada archivo frente a metadata/*.json, guarda evidencia
#           de cuarentena en data/quarantine/, persiste audit_schema_diagnosis,
#           reconstruye y unifica los archivos recuperables bajo los 23 campos
#           canonicos y guarda bronze_trips_reconstructed particionada por
#           (service_type, year, month) de forma idempotente (Regla D07).
# ******************************************************************************
def run_phase2_diagnosis_and_recovery(
    spark: SparkSession,
    config: Dict[str, Any],
    repo_root: str | Path,
    process_id: str,
) -> Tuple[DataFrame, DataFrame, Dict[str, Any]]:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    inv_table = f"{catalog}.{schema}.{config['tables']['audit_file_inventory']}"
    bronze_table = f"{catalog}.{schema}.{config['tables']['bronze_trips_reconstructed']}"

    expected_by_service, canonical_contract = load_metadata_contracts(repo_root)

    # Leer el inventario tecnico generado en la Fase 1
    inv_rows = [row.asDict() for row in spark.table(inv_table).collect()]
    logger.info("Archivos recuperados desde %s: %d", inv_table, len(inv_rows))

    diagnosis_records: List[Dict[str, Any]] = []
    quarantine_entries: List[Dict[str, Any]] = []
    reconstructed_dfs: List[DataFrame] = []

    for inv_row in inv_rows:
        diag, q_entry = diagnose_single_file_schema(
            spark, inv_row, expected_by_service, process_id
        )
        diagnosis_records.append(diag)

        if q_entry is not None:
            quarantine_entries.append(q_entry)

        if diag["is_recoverable"]:
            df_canon = reconstruct_file_to_canonical(spark, inv_row, canonical_contract)
            reconstructed_dfs.append(df_canon)
            logger.info(
                "Reconstruido a canonico [%s]: %s (%s)",
                inv_row["service_type"],
                inv_row["file_name"],
                diag["diagnosis_status"],
            )

    if not reconstructed_dfs:
        raise RuntimeError("No se encontro ningun archivo recuperable para construir Bronze.")

    # Unificar todos los servicios bajo exactamente el mismo esquema de 23 columnas
    df_bronze_union = reduce(DataFrame.union, reconstructed_dfs)

    # Escritura particionada e idempotente en Delta Lake (Regla D07 + optimizacion Spark)
    (
        df_bronze_union.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("service_type", "year", "month")
        .saveAsTable(bronze_table)
    )
    logger.info("Tabla Bronze guardada de forma idempotente: %s", bronze_table)

    # Guardar tabla de diagnostico y reporte JSON de cuarentena
    df_diagnosis = save_diagnosis_idempotent(spark, diagnosis_records, config)

    quarantine_dir = Path(config["databricks"]["volume_base_path"]) / config["paths"]["quarantine"]
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    q_file = quarantine_dir / f"schema_errors_{process_id}.json"
    q_file.write_text(
        json.dumps(quarantine_entries, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    summary = {
        "process_id": process_id,
        "files_diagnosed": len(diagnosis_records),
        "files_recoverable": sum(1 for d in diagnosis_records if d["is_recoverable"]),
        "files_excluded": sum(1 for d in diagnosis_records if not d["is_recoverable"]),
        "bronze_table": bronze_table,
        "quarantine_report_path": str(q_file),
    }

    return df_diagnosis, spark.table(bronze_table), summary
# ******************************************************************************