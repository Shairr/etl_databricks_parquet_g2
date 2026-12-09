# ******************************************************************************
# MODULO: src/schema_recovery.py
# DESCRIPCION: Motor unificado de Fase 2 (Diagnostico y Reconstruccion Canonica)
#              y Fase 3 (Reconstruccion ante Archivos Danados). Compara el
#              esquema real de cada archivo contra los contratos JSON en
#              metadata/, clasifica cada archivo en las 7 categorias oficiales
#              del PDF, intenta recuperacion selectiva por columna y mide
#              perdidas por try_cast, aisla evidencia forense (6 campos
#              obligatorios) en data/quarantine/, actualiza de forma idempotente
#              audit_schema_diagnosis y reconstruye bronze_trips_reconstructed.
# ******************************************************************************

# ==============================================================================
# IMPORTACION DE LIBRERIAS Y SU FUNCION
# ==============================================================================
import json                               # Lee contratos JSON en metadata/ y serializa listas y reportes de cuarentena.
from functools import reduce              # Unifica multiples DataFrames reconstruidos (yellow, green, fhvhv) en Bronze.
from pathlib import Path                  # Maneja rutas de archivos JSON en metadata/ y salidas en el Volume.
from typing import Any, Dict, List, Optional, Tuple  # Anotaciones de tipo para documentar entradas y salidas de funciones.

from delta.tables import DeltaTable       # Ejecuta operaciones Delta MERGE idempotentes sobre audit_schema_diagnosis.
from pyspark.sql import DataFrame, SparkSession  # Sesion de Spark y DataFrames distribuidos (100% PySpark, sin Pandas).
from pyspark.sql import functions as F    # Expresiones distribuidas de Spark (lit, expr, coalesce, sha2, concat_ws, sum).
from pyspark.sql.types import (           # Tipos explicitos de Spark para el esquema evolucionado de audit_schema_diagnosis.
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.utils import get_logger, utc_now # Reutiliza el logger estructurado y la marca de tiempo UTC de src/utils.py.

# Logger propio del modulo de diagnostico y reconstruccion (Fases 2 y 3)
logger = get_logger("src.schema_recovery")

# ******************************************************************************
# CONSTANTE: OFFICIAL_RECOVERY_CATEGORIES
# QUE HACE: Define el catalogo oficial inmutable de las 7 categorias obligatorias
#           exigidas en la Fase 3 del PDF del caso de estudio (pags. 6-7), mas
#           HEALTHY_EXACT_MATCH para archivos sin ninguna desviacion estructural.
# ******************************************************************************
OFFICIAL_RECOVERY_CATEGORIES = (
    "RECUPERABLE_SCHEMA_MISMATCH",
    "RECUPERABLE_MISSING_COLUMNS",
    "RECUPERABLE_TYPE_CASTING",
    "PARTIALLY_RECOVERABLE",
    "NOT_RECOVERABLE_CORRUPT_METADATA",
    "NOT_RECOVERABLE_EMPTY_FILE",
    "NOT_RECOVERABLE_UNSUPPORTED_FORMAT",
)

HEALTHY_CATEGORY = "HEALTHY_EXACT_MATCH"
# ******************************************************************************


# ******************************************************************************
# CONSTANTE: QUARANTINE_REQUIRED_FIELDS
# QUE HACE: Lista los 6 campos obligatorios que debe contener todo registro de
#           cuarentena en data/quarantine/ segun la Fase 3 del PDF (pag. 7).
# ******************************************************************************
QUARANTINE_REQUIRED_FIELDS = (
    "file_path",
    "rejection_reason",
    "captured_exception",
    "processed_at",
    "failed_stage",
    "recommended_action",
)
# ******************************************************************************


# ******************************************************************************
# CONSTANTE: DIAGNOSIS_SCHEMA
# QUE HACE: Define el esquema explicito de la tabla Delta audit_schema_diagnosis
#           (21 columnas: 14 base de Fase 2 + 7 de clasificacion forense Fase 3),
#           registrando diferencias estructurales, categoria oficial, dominio de
#           error, etapa de fallo, excepcion capturada, accion recomendada y
#           conteo de perdidas por try_cast.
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
        # Columnas incorporadas en Fase 3 (clasificacion formal y trazabilidad forense)
        StructField("recovery_category", StringType(), False),
        StructField("recoverability_tier", StringType(), False),
        StructField("error_domain", StringType(), False),
        StructField("failed_stage", StringType(), True),
        StructField("captured_exception", StringType(), True),
        StructField("recommended_action", StringType(), False),
        StructField("cast_null_loss_count", LongType(), True),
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
# FUNCION: build_quarantine_record
# QUE HACE: Construye un diccionario de evidencia forense estandarizado para
#           data/quarantine/ cumpliendo estrictamente los 6 campos obligatorios
#           del PDF (archivo/ruta, motivo de rechazo, excepcion capturada,
#           fecha de procesamiento, etapa donde fallo y accion recomendada),
#           enriquecido con trazabilidad (process_id, categoria y dominio).
# ******************************************************************************
def build_quarantine_record(
    process_id: str,
    file_name: str,
    file_path: str,
    recovery_category: str,
    recoverability_tier: str,
    error_domain: str,
    rejection_reason: str,
    captured_exception: str,
    failed_stage: str,
    recommended_action: str,
    processed_at_iso: str,
) -> Dict[str, Any]:
    return {
        "process_id": process_id,
        "file_name": file_name,
        "file_path": file_path,
        "recovery_category": recovery_category,
        "recoverability_tier": recoverability_tier,
        "error_domain": error_domain,
        "rejection_reason": rejection_reason,
        "captured_exception": captured_exception,
        "processed_at": processed_at_iso,
        "failed_stage": failed_stage,
        "recommended_action": recommended_action,
    }
# ******************************************************************************


# ******************************************************************************
# FUNCION: classify_file_recovery
# QUE HACE: Motor deterministico de clasificacion de la Fase 3 (Reglas R01-R06).
#           Evalua el estado de lectura, errores fisicos, columnas criticas,
#           recuperacion selectiva, perdidas por try_cast y diferencias de
#           esquema para asignar exactamente una de las 7 categorias oficiales
#           del PDF (o HEALTHY_EXACT_MATCH), junto con recoverability_tier,
#           error_domain, failed_stage y recommended_action.
# ******************************************************************************
def classify_file_recovery(
    read_status: str,
    service_type: str,
    file_size_mb: Optional[float],
    record_count: Optional[int],
    error_message: Optional[str],
    missing_columns: List[str],
    missing_critical: List[str],
    extra_columns: List[str],
    type_mismatches: List[str],
    requires_canonical_casting: bool,
    failed_optional_cols: List[str],
    cast_null_loss_count: int,
    phase3_cfg: Dict[str, Any],
) -> Dict[str, Any]:
    err_lower = (error_message or "").lower()
    unsupported_kws = [
        kw.lower() for kw in phase3_cfg.get("unsupported_format_keywords", [])
    ]
    corrupt_kws = [
        kw.lower() for kw in phase3_cfg.get("corrupt_metadata_keywords", [])
    ]
    cast_loss_threshold = int(phase3_cfg.get("partial_cast_loss_threshold", 1))
    valid_services = {"yellow", "green", "fhvhv"}

    # Regla R01: Archivo vacio (0 bytes o 0 filas) -> NOT_RECOVERABLE_EMPTY_FILE
    if (
        read_status == "EMPTY_FILE"
        or (file_size_mb is not None and float(file_size_mb) == 0.0)
        or (read_status == "OK" and record_count == 0)
    ):
        return {
            "is_recoverable": False,
            "recovery_category": "NOT_RECOVERABLE_EMPTY_FILE",
            "recoverability_tier": "NOT_RECOVERABLE",
            "error_domain": "PHYSICAL_FILE_ERROR",
            "diagnosis_status": "NOT_RECOVERABLE_EMPTY_FILE",
            "failed_stage": "Fase 1 - Extraccion",
            "recommended_action": (
                "Solicitar reenvio del archivo al origen; sin datos ni footer Parquet valido."
            ),
        }

    # Regla R04: Recuperacion selectiva parcial exitosa sobre archivo con fallo parcial
    if read_status != "OK" and failed_optional_cols and not missing_critical:
        return {
            "is_recoverable": True,
            "recovery_category": "PARTIALLY_RECOVERABLE",
            "recoverability_tier": "PARTIALLY_RECOVERABLE",
            "error_domain": "PARTIAL_DATA_ERROR",
            "diagnosis_status": "PARTIALLY_RECOVERABLE",
            "failed_stage": "Fase 3 - Recuperacion Selectiva",
            "recommended_action": (
                f"Recuperado parcialmente en Bronze inyectando NULL en columnas danadas "
                f"{failed_optional_cols}; notificar al proveedor para reproceso."
            ),
        }

    # Reglas R02 y R03: Fallo fisico de lectura o archivo fuera de contrato NYC TLC
    if read_status != "OK" or service_type not in valid_services:
        is_unsupported = any(kw in err_lower for kw in unsupported_kws)
        is_corrupt = any(kw in err_lower for kw in corrupt_kws)

        if is_unsupported or (read_status == "OK" and service_type not in valid_services):
            stage = (
                "Fase 1 - Extraccion"
                if read_status != "OK"
                else "Fase 3 - Clasificacion de Formato"
            )
            return {
                "is_recoverable": False,
                "recovery_category": "NOT_RECOVERABLE_UNSUPPORTED_FORMAT",
                "recoverability_tier": "NOT_RECOVERABLE",
                "error_domain": "PHYSICAL_FILE_ERROR",
                "diagnosis_status": "NOT_RECOVERABLE_UNSUPPORTED_FORMAT",
                "failed_stage": stage,
                "recommended_action": (
                    "Validar especificacion Parquet, codec o contrato de servicio con el origen; "
                    "mantener aislado en cuarentena."
                ),
            }

        # Por defecto ante excepcion de lectura / metadata corrupta (incluye is_corrupt)
        return {
            "is_recoverable": False,
            "recovery_category": "NOT_RECOVERABLE_CORRUPT_METADATA",
            "recoverability_tier": "NOT_RECOVERABLE",
            "error_domain": "PHYSICAL_FILE_ERROR",
            "diagnosis_status": "NOT_RECOVERABLE_CORRUPT_METADATA",
            "failed_stage": "Fase 1 - Extraccion",
            "recommended_action": (
                "Archivo fisicamente corrupto (footer/metadatos danados); conservar intacto "
                "en raw/ y mantener evidencia en cuarentena."
            ),
        }

    # Regla R03 / D06: Archivo legible pero sin columnas criticas obligatorias
    if missing_critical:
        return {
            "is_recoverable": False,
            "recovery_category": "NOT_RECOVERABLE_CORRUPT_METADATA",
            "recoverability_tier": "NOT_RECOVERABLE",
            "error_domain": "SCHEMA_ERROR",
            "diagnosis_status": "NOT_RECOVERABLE_CORRUPT_METADATA",
            "failed_stage": "Fase 2/3 - Diagnostico de Esquema",
            "recommended_action": (
                f"Revisar contrato del proveedor; faltan columnas criticas obligatorias: "
                f"{missing_critical}."
            ),
        }

    # Regla R05: Perdida de valores no nulos detectada en try_cast -> PARTIALLY_RECOVERABLE
    if cast_null_loss_count >= cast_loss_threshold:
        return {
            "is_recoverable": True,
            "recovery_category": "PARTIALLY_RECOVERABLE",
            "recoverability_tier": "PARTIALLY_RECOVERABLE",
            "error_domain": "PARTIAL_DATA_ERROR",
            "diagnosis_status": "PARTIALLY_RECOVERABLE",
            "failed_stage": "Fase 3 - Casteo Seguro (try_cast)",
            "recommended_action": (
                f"Se cargaron registros en Bronze con {cast_null_loss_count} celdas convertidas "
                f"a NULL por try_cast; auditar valores incompatibles en origen."
            ),
        }

    # Regla R06: Jerarquia deterministica para archivos recuperables con drift de esquema
    if missing_columns:
        return {
            "is_recoverable": True,
            "recovery_category": "RECUPERABLE_MISSING_COLUMNS",
            "recoverability_tier": "RECOVERABLE",
            "error_domain": "SCHEMA_ERROR",
            "diagnosis_status": "RECUPERABLE_MISSING_COLUMNS",
            "failed_stage": None,
            "recommended_action": (
                "Reconstruido en Bronze inyectando NULL controlado en columnas opcionales "
                "ausentes (principio ausencia != cero)."
            ),
        }

    has_case_diff = any(m.startswith("CASE_DIFF:") for m in type_mismatches)
    if extra_columns or has_case_diff:
        return {
            "is_recoverable": True,
            "recovery_category": "RECUPERABLE_SCHEMA_MISMATCH",
            "recoverability_tier": "RECOVERABLE",
            "error_domain": "SCHEMA_ERROR",
            "diagnosis_status": "RECUPERABLE_SCHEMA_MISMATCH",
            "failed_stage": None,
            "recommended_action": (
                "Reconstruido en Bronze resolviendo alias case-insensitive y proyectando "
                "unicamente las columnas del esquema canonico."
            ),
        }

    has_type_diff = any(not m.startswith("CASE_DIFF:") for m in type_mismatches)
    if has_type_diff or requires_canonical_casting:
        return {
            "is_recoverable": True,
            "recovery_category": "RECUPERABLE_TYPE_CASTING",
            "recoverability_tier": "RECOVERABLE",
            "error_domain": "SCHEMA_ERROR",
            "diagnosis_status": "RECUPERABLE_TYPE_CASTING",
            "failed_stage": None,
            "recommended_action": (
                "Reconstruido en Bronze aplicando casteo seguro try_cast hacia los tipos "
                "del esquema canonico sin perdida de datos."
            ),
        }

    return {
        "is_recoverable": True,
        "recovery_category": HEALTHY_CATEGORY,
        "recoverability_tier": "RECOVERABLE",
        "error_domain": "NONE",
        "diagnosis_status": HEALTHY_CATEGORY,
        "failed_stage": None,
        "recommended_action": (
            "Archivo conforme al contrato esperado y canonico; reconstruido en Bronze sin ajustes."
        ),
    }
# ******************************************************************************


# ******************************************************************************
# FUNCION: attempt_selective_column_recovery
# QUE HACE: Cumple la Regla R04 de la Fase 3. Cuando un archivo de un servicio
#           NYC TLC valido fallo la lectura completa en Fase 1, intenta leer su
#           esquema y probar decodificacion columna por columna. Si las columnas
#           criticas son legibles y solo fallan columnas opcionales, devuelve
#           las listas de columnas legibles y danadas para recuperacion parcial.
# ******************************************************************************
def attempt_selective_column_recovery(
    spark: SparkSession,
    file_path: str,
    critical_cols: List[str],
) -> Tuple[bool, Dict[str, str], List[str], List[str], Optional[str]]:
    try:
        df_probe = spark.read.parquet(file_path)
        actual_cols = {f.name: f.dataType.simpleString() for f in df_probe.schema.fields}
    except Exception as exc:
        return False, {}, [], [], f"{type(exc).__name__}: {str(exc)[:400]}"

    actual_lower = {k.lower(): k for k in actual_cols}
    missing_critical = [c for c in critical_cols if c.lower() not in actual_lower]
    if missing_critical:
        return False, actual_cols, [], missing_critical, None

    failed_optional: List[str] = []
    critical_lower_set = {c.lower() for c in critical_cols}

    for col_name in actual_cols:
        try:
            df_probe.select(F.col(f"`{col_name}`")).limit(1).collect()
        except Exception as exc:
            if col_name.lower() in critical_lower_set:
                return (
                    False,
                    actual_cols,
                    [],
                    [col_name],
                    f"Columna critica ilegible ({col_name}): {type(exc).__name__}: {str(exc)[:300]}",
                )
            failed_optional.append(col_name)

    return len(failed_optional) > 0, actual_cols, failed_optional, [], None
# ******************************************************************************


# ******************************************************************************
# FUNCION: diagnose_single_file_schema
# QUE HACE: Cumple las Actividades 1-4, 10 y 11 de Fase 2 y las Reglas R01-R07
#           de Fase 3. Compara el esquema real contra metadata/expected_schema_*,
#           evalua recuperacion selectiva si hubo fallo parcial, clasifica el
#           archivo en las 7 categorias oficiales del PDF y genera la entrada de
#           cuarentena de 6 campos cuando el archivo es no recuperable o parcial.
# ******************************************************************************
def diagnose_single_file_schema(
    spark: SparkSession,
    inv_row: Dict[str, Any],
    expected_by_service: Dict[str, Any],
    canonical_contract: Dict[str, Any],
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], List[str]]:
    now_utc = utc_now()
    svc = inv_row["service_type"]
    file_path = inv_row["file_path"]
    file_name = inv_row["file_name"]
    read_status = inv_row["read_status"]
    phase3_cfg = config.get("phase3_recovery", {})

    missing: List[str] = []
    extra: List[str] = []
    mismatches: List[str] = []
    missing_critical: List[str] = []
    failed_optional_cols: List[str] = []
    requires_canonical_casting = False
    captured_exc = inv_row.get("error_message")

    actual_cols: Dict[str, str] = {}

    # Intento de recuperacion selectiva (Regla R04) si fallo lectura en un servicio TLC
    if (
        read_status == "CORRUPT_OR_UNREADABLE"
        and svc in expected_by_service
        and phase3_cfg.get("enable_selective_column_recovery", True)
    ):
        (
            partial_ok,
            probed_cols,
            failed_opt,
            crit_fail,
            probe_exc,
        ) = attempt_selective_column_recovery(
            spark, file_path, expected_by_service[svc]["critical_columns"]
        )
        if probe_exc:
            captured_exc = probe_exc
        if partial_ok:
            actual_cols = probed_cols
            failed_optional_cols = failed_opt
        elif crit_fail:
            missing_critical = crit_fail

    # Inspeccion estructural para archivos legibles de servicios NYC TLC (Regla D01)
    if read_status == "OK" and svc in expected_by_service:
        df_sample = spark.read.parquet(file_path)
        actual_cols = {f.name: f.dataType.simpleString() for f in df_sample.schema.fields}

    if actual_cols and svc in expected_by_service:
        expected_cfg = expected_by_service[svc]
        expected_cols: Dict[str, str] = expected_cfg["columns"]
        critical_cols: List[str] = expected_cfg["critical_columns"]

        actual_lower = {k.lower(): (k, v) for k, v in actual_cols.items()}
        expected_lower = {k.lower(): (k, v) for k, v in expected_cols.items()}

        for exp_low, (exp_name, exp_type) in expected_lower.items():
            if exp_low not in actual_lower:
                missing.append(exp_name)
            else:
                act_name, act_type = actual_lower[exp_low]
                if act_name != exp_name:
                    mismatches.append(f"CASE_DIFF:{act_name}->{exp_name}")
                if act_type != exp_type:
                    mismatches.append(f"{act_name}:{act_type}!=expected({exp_type})")

        for act_low, (act_name, _) in actual_lower.items():
            if act_low not in expected_lower:
                extra.append(act_name)

        missing_critical = [c for c in critical_cols if c.lower() not in actual_lower]

        # Verificar si algun campo mapeado requiere casteo hacia el tipo canonico
        svc_map = canonical_contract["homologation_map"].get(svc, {})
        for col_def in canonical_contract["canonical_columns"]:
            c_name = col_def["name"]
            c_type = col_def["type"]
            candidates = svc_map.get(c_name, [])
            if candidates == ["__DERIVED_FHVHV_TOTAL__"]:
                continue
            for cand in candidates:
                if cand.lower() in actual_lower:
                    _, act_type = actual_lower[cand.lower()]
                    if act_type != c_type:
                        requires_canonical_casting = True
                    break

    cls = classify_file_recovery(
        read_status=read_status,
        service_type=svc,
        file_size_mb=inv_row.get("file_size_mb"),
        record_count=inv_row.get("record_count"),
        error_message=captured_exc,
        missing_columns=missing,
        missing_critical=missing_critical,
        extra_columns=extra,
        type_mismatches=mismatches,
        requires_canonical_casting=requires_canonical_casting,
        failed_optional_cols=failed_optional_cols,
        cast_null_loss_count=0,
        phase3_cfg=phase3_cfg,
    )

    exclusion_reason = None
    if not cls["is_recoverable"]:
        exclusion_reason = (
            captured_exc
            or (
                f"Faltan columnas criticas obligatorias: {missing_critical}"
                if missing_critical
                else f"Archivo excluido ({cls['recovery_category']}) | service_type={svc}."
            )
        )
    elif cls["recovery_category"] == "PARTIALLY_RECOVERABLE":
        exclusion_reason = (
            f"Recuperacion parcial: columnas opcionales danadas excluidas {failed_optional_cols}."
        )

    diag: Dict[str, Any] = {
        "process_id": process_id,
        "service_type": svc,
        "file_name": file_name,
        "file_path": file_path,
        "partition_year": inv_row["partition_year"],
        "partition_month": inv_row["partition_month"],
        "read_status": read_status,
        "is_recoverable": cls["is_recoverable"],
        "diagnosis_status": cls["diagnosis_status"],
        "missing_columns": json.dumps(missing, ensure_ascii=False) if actual_cols else None,
        "extra_columns": json.dumps(extra, ensure_ascii=False) if actual_cols else None,
        "type_mismatches": json.dumps(mismatches, ensure_ascii=False) if actual_cols else None,
        "exclusion_reason": exclusion_reason,
        "diagnosed_at": now_utc,
        "recovery_category": cls["recovery_category"],
        "recoverability_tier": cls["recoverability_tier"],
        "error_domain": cls["error_domain"],
        "failed_stage": cls["failed_stage"],
        "captured_exception": captured_exc,
        "recommended_action": cls["recommended_action"],
        "cast_null_loss_count": 0 if cls["is_recoverable"] else None,
    }

    quarantine_entry = None
    if (not cls["is_recoverable"]) or (cls["recovery_category"] == "PARTIALLY_RECOVERABLE"):
        quarantine_entry = build_quarantine_record(
            process_id=process_id,
            file_name=file_name,
            file_path=file_path,
            recovery_category=cls["recovery_category"],
            recoverability_tier=cls["recoverability_tier"],
            error_domain=cls["error_domain"],
            rejection_reason=exclusion_reason or cls["recovery_category"],
            captured_exception=captured_exc or exclusion_reason or "Sin excepcion de runtime",
            failed_stage=cls["failed_stage"] or "Fase 2/3 - Diagnostico de Esquema",
            recommended_action=cls["recommended_action"],
            processed_at_iso=now_utc.isoformat(),
        )

    return diag, quarantine_entry, failed_optional_cols
# ******************************************************************************


# ******************************************************************************
# FUNCION: reconstruct_file_to_canonical
# QUE HACE: Cumple las Actividades 5-9 de Fase 2 (Reglas D02-D05) y la Regla R05
#           de Fase 3. Lee un archivo Parquet recuperable con lectura selectiva,
#           excluye columnas opcionales danadas si proviene de recuperacion
#           parcial, homologa nombres segun canonical_schema_trips.json, deriva
#           total_amount en FHVHV, aplica try_cast seguro midiendo perdidas de
#           conversion (cast_null_loss_count) y genera las 23 columnas canonicas.
# ******************************************************************************
def reconstruct_file_to_canonical(
    spark: SparkSession,
    inv_row: Dict[str, Any],
    canonical_contract: Dict[str, Any],
    failed_optional_cols: Optional[List[str]] = None,
) -> Tuple[DataFrame, int]:
    svc = inv_row["service_type"]
    file_path = inv_row["file_path"]
    file_name = inv_row["file_name"]
    part_year = int(inv_row["partition_year"])
    part_month = int(inv_row["partition_month"])
    blocked_lower = {c.lower() for c in (failed_optional_cols or [])}

    df_raw = spark.read.parquet(file_path)

    # Mapa insensible a mayusculas (Regla D02: resuelve Airport_fee vs airport_fee)
    actual_lower_map = {f.name.lower(): (f.name, f.dataType.simpleString()) for f in df_raw.schema.fields}
    svc_map: Dict[str, List[str]] = canonical_contract["homologation_map"][svc]
    canonical_defs: List[Dict[str, Any]] = canonical_contract["canonical_columns"]

    # Lectura selectiva de columnas (optimizacion Spark): proyectamos solo lo necesario
    select_exprs = []
    cast_loss_exprs = []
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
                fare_info = actual_lower_map.get("base_passenger_fare")
                tolls_info = actual_lower_map.get("tolls")
                tax_info = actual_lower_map.get("sales_tax")

                fare_expr = (
                    F.coalesce(F.expr(f"try_cast(`{fare_info[0]}` AS double)"), F.lit(0.0))
                    if fare_info and "base_passenger_fare" not in blocked_lower
                    else F.lit(0.0)
                )
                tolls_expr = (
                    F.coalesce(F.expr(f"try_cast(`{tolls_info[0]}` AS double)"), F.lit(0.0))
                    if tolls_info and "tolls" not in blocked_lower
                    else F.lit(0.0)
                )
                tax_expr = (
                    F.coalesce(F.expr(f"try_cast(`{tax_info[0]}` AS double)"), F.lit(0.0))
                    if tax_info and "sales_tax" not in blocked_lower
                    else F.lit(0.0)
                )
                select_exprs.append((fare_expr + tolls_expr + tax_expr).cast("double").alias("total_amount"))
                continue

            # Buscar primera columna equivalente existente que no este danada (Reglas D02 y R04)
            matched_col = None
            matched_type = None
            for cand in candidates:
                cand_low = cand.lower()
                if cand_low in actual_lower_map and cand_low not in blocked_lower:
                    matched_col, matched_type = actual_lower_map[cand_low]
                    break

            if matched_col is not None:
                # Regla D05: casteo seguro con try_cast para tolerar tipos incompatibles
                select_exprs.append(
                    F.expr(f"try_cast(`{matched_col}` AS {c_type})").alias(c_name)
                )
                # Regla R05: medir perdidas reales de conversion solo si el tipo difiere
                if matched_type != c_type:
                    cast_loss_exprs.append(
                        F.sum(
                            F.when(
                                F.col(f"`{matched_col}`").isNotNull()
                                & F.expr(f"try_cast(`{matched_col}` AS {c_type})").isNull(),
                                F.lit(1),
                            ).otherwise(F.lit(0))
                        ).alias(f"loss_{c_name}")
                    )
            else:
                # Regla D04: columna ausente o danada -> NULL controlado (ausencia != cero)
                select_exprs.append(F.lit(None).cast(c_type).alias(c_name))

    # Telemetria distribuida de perdidas por try_cast (sin Pandas ni .cache())
    cast_null_loss_count = 0
    if cast_loss_exprs:
        loss_row = df_raw.agg(*cast_loss_exprs).collect()[0]
        cast_null_loss_count = int(sum(int(v or 0) for v in loss_row))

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
    return df_with_id.select(*ordered_cols), cast_null_loss_count
# ******************************************************************************


# ******************************************************************************
# FUNCION: save_diagnosis_idempotent
# QUE HACE: Persiste la tabla Delta workspace.nyc_taxi_etl.audit_schema_diagnosis
#           con sus 21 columnas (Fase 2 + Fase 3). Si la tabla ya existe con el
#           esquema anterior de 14 columnas, evoluciona el esquema de forma
#           controlada (overwriteSchema) una sola vez y en las siguientes
#           corridas aplica Delta MERGE por file_path para 0 duplicados.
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
        existing_cols = set(spark.table(full_table).columns)
        new_cols = set(df_new.columns)
        if not new_cols.issubset(existing_cols):
            (
                df_new.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .saveAsTable(full_table)
            )
            logger.info(
                "Esquema de %s evolucionado a %d columnas (Fase 3) con %d filas.",
                full_table,
                len(df_new.columns),
                df_new.count(),
            )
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
# QUE HACE: Orquestador principal de Fases 2 y 3. Lee audit_file_inventory,
#           diagnostica y clasifica cada archivo en las 7 categorias oficiales
#           del PDF, reconstruye los archivos recuperables/parciales a Bronze
#           midiendo perdidas por try_cast, guarda evidencia forense de 6 campos
#           directamente en data/quarantine/damaged_files_quarantine_<id>.json,
#           actualiza audit_schema_diagnosis de forma idempotente y persiste
#           bronze_trips_reconstructed particionada por (service_type, year, month).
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
    phase3_cfg = config.get("phase3_recovery", {})
    cast_loss_threshold = int(phase3_cfg.get("partial_cast_loss_threshold", 1))

    expected_by_service, canonical_contract = load_metadata_contracts(repo_root)

    # Leer el inventario tecnico generado en la Fase 1
    inv_rows = [row.asDict() for row in spark.table(inv_table).collect()]
    logger.info("Archivos recuperados desde %s: %d", inv_table, len(inv_rows))

    diagnosis_records: List[Dict[str, Any]] = []
    quarantine_entries: List[Dict[str, Any]] = []
    reconstructed_dfs: List[DataFrame] = []

    for inv_row in inv_rows:
        diag, q_entry, failed_opt_cols = diagnose_single_file_schema(
            spark=spark,
            inv_row=inv_row,
            expected_by_service=expected_by_service,
            canonical_contract=canonical_contract,
            config=config,
            process_id=process_id,
        )

        if diag["is_recoverable"]:
            df_canon, cast_loss_count = reconstruct_file_to_canonical(
                spark=spark,
                inv_row=inv_row,
                canonical_contract=canonical_contract,
                failed_optional_cols=failed_opt_cols,
            )
            diag["cast_null_loss_count"] = cast_loss_count

            # Regla R05: si try_cast genero perdidas, reclasificar como PARTIALLY_RECOVERABLE
            if cast_loss_count >= cast_loss_threshold and diag["recovery_category"] != "PARTIALLY_RECOVERABLE":
                diag["recovery_category"] = "PARTIALLY_RECOVERABLE"
                diag["recoverability_tier"] = "PARTIALLY_RECOVERABLE"
                diag["error_domain"] = "PARTIAL_DATA_ERROR"
                diag["diagnosis_status"] = "PARTIALLY_RECOVERABLE"
                diag["failed_stage"] = "Fase 3 - Casteo Seguro (try_cast)"
                diag["exclusion_reason"] = (
                    f"Perdida parcial por try_cast: {cast_loss_count} celdas no convertibles pasaron a NULL."
                )
                diag["recommended_action"] = (
                    f"Se cargaron registros en Bronze con {cast_loss_count} celdas convertidas a NULL "
                    f"por try_cast; auditar valores incompatibles en origen."
                )
                q_entry = build_quarantine_record(
                    process_id=process_id,
                    file_name=diag["file_name"],
                    file_path=diag["file_path"],
                    recovery_category=diag["recovery_category"],
                    recoverability_tier=diag["recoverability_tier"],
                    error_domain=diag["error_domain"],
                    rejection_reason=diag["exclusion_reason"],
                    captured_exception=diag["exclusion_reason"],
                    failed_stage=diag["failed_stage"],
                    recommended_action=diag["recommended_action"],
                    processed_at_iso=diag["diagnosed_at"].isoformat(),
                )

            reconstructed_dfs.append(df_canon)
            logger.info(
                "Reconstruido a canonico [%s]: %s (%s | cast_loss=%d)",
                inv_row["service_type"],
                inv_row["file_name"],
                diag["recovery_category"],
                cast_loss_count,
            )

        diagnosis_records.append(diag)
        if q_entry is not None:
            quarantine_entries.append(q_entry)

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

    # Guardar tabla de diagnostico evolucionada (Fase 2 + Fase 3)
    df_diagnosis = save_diagnosis_idempotent(spark, diagnosis_records, config)

    # Guardar evidencia de cuarentena directamente en data/quarantine/ (sin subcarpetas)
    quarantine_dir = Path(config["databricks"]["volume_base_path"]) / config["paths"]["quarantine"]
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    q_file = quarantine_dir / f"damaged_files_quarantine_{process_id}.json"
    q_file.write_text(
        json.dumps(quarantine_entries, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    category_counts: Dict[str, int] = {}
    for d in diagnosis_records:
        cat = d["recovery_category"]
        category_counts[cat] = category_counts.get(cat, 0) + 1

    summary = {
        "process_id": process_id,
        "files_diagnosed": len(diagnosis_records),
        "files_recoverable": sum(1 for d in diagnosis_records if d["recoverability_tier"] == "RECOVERABLE"),
        "files_partially_recoverable": sum(
            1 for d in diagnosis_records if d["recoverability_tier"] == "PARTIALLY_RECOVERABLE"
        ),
        "files_not_recoverable": sum(
            1 for d in diagnosis_records if d["recoverability_tier"] == "NOT_RECOVERABLE"
        ),
        "category_breakdown": category_counts,
        "bronze_table": bronze_table,
        "quarantine_report_path": str(q_file),
    }

    return df_diagnosis, spark.table(bronze_table), summary
# ******************************************************************************
