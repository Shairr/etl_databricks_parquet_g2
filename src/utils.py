import hashlib       # Calcula hashes criptograficos (SHA-256) para generar la huella del esquema.
import json          # Serializa listas/diccionarios a texto JSON deterministico antes de calcular el hash.
import logging       # Registra eventos, advertencias y errores del pipeline con fecha y nivel de severidad.
import re            # Expresiones regulares para extraer service_type, year y month desde la ruta del archivo.
import uuid          # Genera identificadores unicos universales para construir el process_id de cada corrida.
from datetime import datetime, timezone  # Maneja fechas y marcas de tiempo estandarizadas en zona horaria UTC.
from pathlib import Path                 # Manipula rutas de archivos y carpetas de forma segura y multiplataforma.
from typing import Any, Dict, Optional, Tuple  # Anotaciones de tipo para hacer el codigo mas claro y mantenible.
import yaml                              # Lee y parsea el archivo externo de configuracion config/etl_config.yaml.
from pyspark.sql.types import StructType # Representa la estructura (esquema de columnas y tipos) de un DataFrame Spark.


# ******************************************************************************
# FUNCION: get_logger
# QUE HACE: Crea y configura un registrador (logger) estandarizado con fecha UTC,
#           nivel de mensaje (INFO, WARNING, ERROR) y nombre del modulo, para
#           mantener trazabilidad clara durante toda la ejecucion del pipeline.
# ******************************************************************************
def get_logger(name: str = "etl_pipeline") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger
# ******************************************************************************


# ******************************************************************************
# FUNCION: load_config
# QUE HACE: Lee el archivo externo config/etl_config.yaml y devuelve su contenido
#           como un diccionario de Python. Si el archivo no existe, detiene el
#           proceso con un error claro.
# ******************************************************************************
def load_config(config_path: str | Path) -> Dict[str, Any]:
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"No se encontro el archivo de configuracion: {path}")
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)
# ******************************************************************************


# ******************************************************************************
# FUNCION: generate_process_id
# QUE HACE: Genera un identificador unico por cada ejecucion del pipeline con
#           formato ETL_YYYYMMDD_HHMMSS_<8_caracteres_uuid>. Permite auditar
#           y diferenciar corridas sucesivas sin perder trazabilidad.
# ******************************************************************************
def generate_process_id(prefix: str = "ETL") -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    short_uid = uuid.uuid4().hex[:8]
    return f"{prefix}_{ts}_{short_uid}"
# ******************************************************************************


# ******************************************************************************
# FUNCION: utc_now
# QUE HACE: Devuelve la fecha y hora exacta actual en formato UTC (zona horaria
#           universal) para llenar el campo processed_at y los manifiestos.
# ******************************************************************************
def utc_now() -> datetime:
    return datetime.now(timezone.utc)
# ******************************************************************************


# ******************************************************************************
# FUNCION: compute_schema_hash
# QUE HACE: Toma el esquema Spark de un archivo Parquet,
#           ordena alfabeticamente cada par (nombre_columna, tipo_dato) y calcula
#           su hash SHA-256. Si dos archivos tienen el mismo hash, su esquema es
#           identico; si difiere, existe cambio de esquema (schema drift).
# ******************************************************************************
def compute_schema_hash(schema: StructType) -> str:
    normalized = sorted(
        [(field.name, field.dataType.simpleString()) for field in schema.fields],
        key=lambda x: x[0],
    )
    payload = json.dumps(normalized, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
# ******************************************************************************


# ******************************************************************************
# FUNCION: parse_file_metadata_from_path
# QUE HACE: Analiza la ruta fisica de un archivo dentro de data/raw/ usando
#           expresiones regulares y extrae automaticamente:
#           (source_system, service_type, partition_year, partition_month).
#           Para archivos en bad_parquet/, devuelve anio y mes como None.
# ******************************************************************************
def parse_file_metadata_from_path(
    file_path: str,
) -> Tuple[str, str, Optional[int], Optional[int]]:
    norm_path = file_path.replace("\\", "/")

    if "/bad_parquet/" in norm_path:
        return ("apache_parquet_testing", "bad_parquet", None, None)

    service_match = re.search(r"/raw/(yellow|green|fhvhv)/", norm_path)
    service_type = service_match.group(1) if service_match else "unknown"
    source_system = "nyc_tlc" if service_type in {"yellow", "green", "fhvhv"} else "unknown"

    year_match = re.search(r"year=(\d{4})", norm_path)
    month_match = re.search(r"month=(\d{1,2})", norm_path)

    partition_year = int(year_match.group(1)) if year_match else None
    partition_month = int(month_match.group(1)) if month_match else None

    return (source_system, service_type, partition_year, partition_month)
# ******************************************************************************