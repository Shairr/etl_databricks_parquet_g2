"""Motor de Enriquecimiento Analitico y Carga Gold (Fases 6 y 7 - PySpark / Databricks Serverless)."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

GOLD_TRIPS_CLEAN_COLUMNS = [
    "trip_id",
    "service_type",
    "pickup_datetime",
    "dropoff_datetime",
    "trip_duration_minutes",
    "trip_distance",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "tip_percentage",
    "average_speed_mph",
    "year",
    "month",
    "source_file",
]

GOLD_DAILY_REVENUE_COLUMNS = [
    "service_type",
    "trip_date",
    "total_trips",
    "total_revenue",
    "average_fare",
    "average_tip",
    "average_trip_distance",
    "average_trip_duration",
    "rejected_records",
    "quality_percentage",
]

GOLD_LOCATION_PERFORMANCE_COLUMNS = [
    "service_type",
    "pickup_location_id",
    "dropoff_location_id",
    "total_trips",
    "total_revenue",
    "average_fare",
    "average_distance",
    "average_duration",
    "suspicious_trip_count",
]


def _fqn(config: Dict[str, Any], table_key: str, default_name: str) -> str:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    table_name = config.get("tables", {}).get(table_key, default_name)
    return f"{catalog}.{schema}.{table_name}"


def run_phase6_gold_enrichment(
    spark: SparkSession,
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[DataFrame, DataFrame, DataFrame, Dict[str, Any]]:
    """Construye y persiste de forma idempotente las 3 tablas analiticas Gold."""
    p6_cfg = config.get("phase6_gold", {})
    now_utc = datetime.now(timezone.utc)

    # Tablas origen (Silver y Auditoria de Calidad)
    silver_val_tbl = _fqn(config, "silver_trips_validated", "silver_trips_validated")
    silver_trans_tbl = _fqn(config, "silver_trips_transformed", "silver_trips_transformed")
    metrics_tbl = _fqn(config, "quality_metrics_summary", "quality_metrics_summary")

    # Tablas destino (Gold)
    gold_clean_tbl = _fqn(config, "gold_trips_clean", "gold_trips_clean")
    gold_daily_tbl = _fqn(config, "gold_daily_revenue", "gold_daily_revenue")
    gold_loc_tbl = _fqn(config, "gold_location_performance", "gold_location_performance")

    # 1) Tabla gold_trips_clean (17 columnas, particionada por service_type, year, month)
    df_gold_clean = spark.table(silver_val_tbl).select(*GOLD_TRIPS_CLEAN_COLUMNS)
    (
        df_gold_clean.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("maxRecordsPerFile", int(p6_cfg.get("max_records_per_file", 1000000)))
        .partitionBy("service_type", "year", "month")
        .saveAsTable(gold_clean_tbl)
    )
    logger.info("Tabla Gold granular guardada: %s", gold_clean_tbl)

    df_clean_saved = spark.table(gold_clean_tbl)

    # 2) Tabla gold_daily_revenue (10 columnas)
    df_metrics = spark.table(metrics_tbl).select(
        "service_type",
        "year",
        "month",
        "rejected_records",
        "quality_percentage",
    )

    df_daily_base = (
        df_clean_saved
        .withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("service_type", "trip_date", "year", "month")
        .agg(
            F.count("*").cast("long").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).cast("double").alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).cast("double").alias("average_fare"),
            F.round(F.avg("tip_amount"), 2).cast("double").alias("average_tip"),
            F.round(F.avg("trip_distance"), 2).cast("double").alias("average_trip_distance"),
            F.round(F.avg("trip_duration_minutes"), 2).cast("double").alias("average_trip_duration"),
        )
    )

    df_gold_daily = (
        df_daily_base
        .join(df_metrics, ["service_type", "year", "month"], "left")
        .select(
            "service_type",
            "trip_date",
            "total_trips",
            "total_revenue",
            "average_fare",
            "average_tip",
            "average_trip_distance",
            "average_trip_duration",
            F.coalesce(F.col("rejected_records"), F.lit(0)).cast("long").alias("rejected_records"),
            F.coalesce(F.col("quality_percentage"), F.lit(0.0)).cast("double").alias("quality_percentage"),
        )
        .orderBy("trip_date", "service_type")
    )

    (
        df_gold_daily.coalesce(int(p6_cfg.get("daily_revenue_coalesce", 2)))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_daily_tbl)
    )
    logger.info("Tabla Gold ingresos diarios guardada: %s", gold_daily_tbl)

    # 3) Tabla gold_location_performance (9 columnas)
    df_susp_loc = (
        spark.table(silver_trans_tbl)
        .filter(F.col("is_suspicious_trip") == True)
        .groupBy("service_type", "pickup_location_id", "dropoff_location_id")
        .agg(F.count("*").cast("long").alias("suspicious_trip_count"))
    )

    df_loc_base = (
        df_clean_saved
        .groupBy("service_type", "pickup_location_id", "dropoff_location_id")
        .agg(
            F.count("*").cast("long").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).cast("double").alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).cast("double").alias("average_fare"),
            F.round(F.avg("trip_distance"), 2).cast("double").alias("average_distance"),
            F.round(F.avg("trip_duration_minutes"), 2).cast("double").alias("average_duration"),
        )
    )

    df_gold_loc = (
        df_loc_base
        .join(df_susp_loc, ["service_type", "pickup_location_id", "dropoff_location_id"], "left")
        .select(
            "service_type",
            "pickup_location_id",
            "dropoff_location_id",
            "total_trips",
            "total_revenue",
            "average_fare",
            "average_distance",
            "average_duration",
            F.coalesce(F.col("suspicious_trip_count"), F.lit(0)).cast("long").alias("suspicious_trip_count"),
        )
        .orderBy(F.desc("total_revenue"))
    )

    (
        df_gold_loc.coalesce(int(p6_cfg.get("location_perf_coalesce", 4)))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_loc_tbl)
    )
    logger.info("Tabla Gold desempeno por ubicacion guardada: %s", gold_loc_tbl)

    df_daily_saved = spark.table(gold_daily_tbl)
    df_loc_saved = spark.table(gold_loc_tbl)

    # Conciliacion y manifiesto en Unity Catalog Volume
    clean_count = df_clean_saved.count()
    daily_trips_sum = df_daily_saved.agg(F.sum("total_trips")).collect()[0][0] or 0
    loc_trips_sum = df_loc_saved.agg(F.sum("total_trips")).collect()[0][0] or 0

    summary = {
        "process_id": process_id,
        "executed_utc": now_utc.isoformat(),
        "gold_trips_clean_records": clean_count,
        "gold_daily_revenue_rows": df_daily_saved.count(),
        "gold_daily_revenue_trips_sum": int(daily_trips_sum),
        "gold_location_performance_rows": df_loc_saved.count(),
        "gold_location_performance_trips_sum": int(loc_trips_sum),
        "gold_reconciliation_exact": (clean_count == daily_trips_sum == loc_trips_sum),
        "tables": {
            "gold_trips_clean": gold_clean_tbl,
            "gold_daily_revenue": gold_daily_tbl,
            "gold_location_performance": gold_loc_tbl,
        },
    }

    audit_dir = Path(p6_cfg.get("audit_volume_dir", "/Volumes/workspace/nyc_taxi_etl/etl_data/audit"))
    audit_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = audit_dir / f"phase6_manifest_{process_id}.json"
    manifest_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    summary["manifest_path"] = str(manifest_path)

    return df_clean_saved, df_daily_saved, df_loc_saved, summary

# ******************************************************************************
# ******************************************************************************
#                 FASE 7: CARGA Y VERIFICACION EN BASE DE DATOS
#                 (Delta Lake sobre Unity Catalog - Databricks)
# ******************************************************************************
# ******************************************************************************
from pyspark.sql.types import (  # Esquema explicito de la tabla audit_load_verification.
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.quality_rules import QUALITY_METRICS_COLUMNS, QUALITY_REJECTED_COLUMNS

# Columnas obligatorias de audit_file_inventory (Fase 1 del PDF).
AUDIT_FILE_INVENTORY_COLUMNS = [
    "process_id",
    "source_system",
    "service_type",
    "file_name",
    "file_path",
    "file_size_mb",
    "partition_year",
    "partition_month",
    "read_status",
    "record_count",
    "column_count",
    "schema_hash",
    "error_message",
    "processed_at",
]

# Las 6 tablas que el PDF exige en la base de datos destino:
# clave -> (columnas obligatorias, comentario que se registra en el catalogo).
PHASE7_REQUIRED_TABLES: Dict[str, Tuple[list, str]] = {
    "gold_trips_clean": (
        GOLD_TRIPS_CLEAN_COLUMNS,
        "Capa Gold: viajes limpios y validados de yellow, green y fhvhv bajo el esquema canonico.",
    ),
    "gold_daily_revenue": (
        GOLD_DAILY_REVENUE_COLUMNS,
        "Capa Gold: resumen diario de viajes e ingresos por servicio, con calidad del periodo.",
    ),
    "gold_location_performance": (
        GOLD_LOCATION_PERFORMANCE_COLUMNS,
        "Capa Gold: desempeno por par de zonas origen-destino, con conteo de viajes sospechosos.",
    ),
    "quality_rejected_records": (
        QUALITY_REJECTED_COLUMNS,
        "Calidad: registros rechazados en Fases 4 y 5 con regla, columna, valor original y motivo.",
    ),
    "quality_metrics_summary": (
        QUALITY_METRICS_COLUMNS,
        "Calidad: metricas por servicio, anio y mes (total, validos, rechazados, porcentaje de calidad).",
    ),
    "audit_file_inventory": (
        AUDIT_FILE_INVENTORY_COLUMNS,
        "Auditoria: inventario tecnico de cada archivo Parquet leido en la Fase 1.",
    ),
}

# Las 3 consultas de verificacion obligatorias del PDF (Fase 7).
# {db} se reemplaza por catalogo.esquema (por ejemplo workspace.nyc_taxi_etl).
PHASE7_VERIFICATION_QUERIES: Dict[str, str] = {
    "q1_revenue_by_service": """
        SELECT
            service_type,
            COUNT(*) AS total_trips,
            SUM(total_amount) AS total_revenue
        FROM {db}.gold_trips_clean
        GROUP BY service_type
        ORDER BY total_revenue DESC
    """,
    "q2_quality_by_period": """
        SELECT
            service_type,
            year,
            month,
            total_records,
            valid_records,
            rejected_records,
            quality_percentage
        FROM {db}.quality_metrics_summary
        ORDER BY year, month, service_type
    """,
    "q3_top20_routes": """
        SELECT
            pickup_location_id,
            dropoff_location_id,
            COUNT(*) AS total_trips,
            SUM(total_amount) AS total_revenue,
            AVG(trip_duration_minutes) AS avg_duration
        FROM {db}.gold_trips_clean
        GROUP BY pickup_location_id, dropoff_location_id
        ORDER BY total_revenue DESC
        LIMIT 20
    """,
}

# Esquema explicito de la tabla de evidencia de carga (una fila por tabla destino).
AUDIT_LOAD_VERIFICATION_SCHEMA = StructType(
    [
        StructField("process_id", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("full_table_name", StringType(), False),
        StructField("table_exists", BooleanType(), False),
        StructField("table_format", StringType(), True),
        StructField("row_count", LongType(), True),
        StructField("column_count", IntegerType(), True),
        StructField("missing_columns", StringType(), True),
        StructField("schema_ok", BooleanType(), False),
        StructField("partition_columns", StringType(), True),
        StructField("num_files", LongType(), True),
        StructField("size_mb", DoubleType(), True),
        StructField("delta_version", LongType(), True),
        StructField("load_status", StringType(), False),
        StructField("verified_at", TimestampType(), False),
    ]
)


# ******************************************************************************
# FUNCION: _json_safe
# QUE HACE: Convierte valores de Spark (Decimal, fechas, timestamps) a tipos que
#           se pueden guardar en JSON, para dejar evidencia de las consultas.
# ******************************************************************************
def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat()
    try:
        return float(value)  # Decimal
    except (TypeError, ValueError):
        return str(value)
# ******************************************************************************


# ******************************************************************************
# FUNCION: inspect_target_table
# QUE HACE: Revisa una tabla destino en el catalogo: si existe, su formato,
#           filas, columnas obligatorias faltantes, particiones, numero de
#           archivos, tamano y version Delta. Nunca lanza excepcion: un error
#           queda registrado como load_status = ERROR con su mensaje.
# ******************************************************************************
def inspect_target_table(
    spark: SparkSession,
    table_name: str,
    full_table: str,
    expected_columns: list,
    process_id: str,
    verified_at: datetime,
) -> Dict[str, Any]:
    record: Dict[str, Any] = {
        "process_id": process_id,
        "table_name": table_name,
        "full_table_name": full_table,
        "table_exists": False,
        "table_format": None,
        "row_count": None,
        "column_count": None,
        "missing_columns": None,
        "schema_ok": False,
        "partition_columns": None,
        "num_files": None,
        "size_mb": None,
        "delta_version": None,
        "load_status": "MISSING_TABLE",
        "verified_at": verified_at,
    }

    if not spark.catalog.tableExists(full_table):
        logger.warning("Tabla obligatoria NO encontrada en el catalogo: %s", full_table)
        return record

    try:
        df = spark.table(full_table)
        missing = [c for c in expected_columns if c not in df.columns]
        detail = spark.sql(f"DESCRIBE DETAIL {full_table}").collect()[0].asDict()
        history = spark.sql(f"DESCRIBE HISTORY {full_table} LIMIT 1").collect()

        record.update(
            {
                "table_exists": True,
                "table_format": detail.get("format"),
                "row_count": int(df.count()),
                "column_count": len(df.columns),
                "missing_columns": ",".join(missing) if missing else None,
                "schema_ok": not missing,
                "partition_columns": ",".join(detail.get("partitionColumns") or []) or None,
                "num_files": int(detail.get("numFiles") or 0),
                "size_mb": round(float(detail.get("sizeInBytes") or 0) / 1048576.0, 2),
                "delta_version": int(history[0]["version"]) if history else None,
            }
        )
        record["load_status"] = "LOADED_OK" if not missing else "SCHEMA_MISMATCH"
    except Exception as exc:  # Evidencia del fallo sin detener la verificacion.
        record["table_exists"] = True
        record["load_status"] = f"ERROR: {type(exc).__name__}: {str(exc)[:300]}"
        logger.error("No se pudo inspeccionar %s: %s", full_table, exc)

    return record
# ******************************************************************************


# ******************************************************************************
# FUNCION: register_table_comments
# QUE HACE: Escribe en el catalogo (Unity Catalog) una descripcion de cada tabla
#           obligatoria con COMMENT ON TABLE, para que la base de datos quede
#           documentada y sea consultable por cualquier analista.
#           Es idempotente: repetirlo solo vuelve a escribir el mismo texto.
# ******************************************************************************
def register_table_comments(spark: SparkSession, config: Dict[str, Any]) -> None:
    for table_key, (_, comment) in PHASE7_REQUIRED_TABLES.items():
        full_table = _fqn(config, table_key, table_key)
        if not spark.catalog.tableExists(full_table):
            continue
        safe_comment = comment.replace("'", "\\'")
        try:
            spark.sql(f"COMMENT ON TABLE {full_table} IS '{safe_comment}'")
        except Exception as exc:  # Falta de permisos no invalida la carga.
            logger.warning("No se pudo registrar comentario en %s: %s", full_table, exc)
# ******************************************************************************


# ******************************************************************************
# FUNCION: run_integrity_checks
# QUE HACE: Comprueba, con consultas sobre la base de datos ya cargada, que los
#           datos son consistentes entre capas:
#           1) gold_trips_clean == silver_trips_validated (nada se perdio al cargar).
#           2) bronze == validados + rechazados (todo registro tiene destino).
#           3) quality_metrics_summary cuadra con bronze y consigo misma.
#           4) gold_daily_revenue y gold_location_performance suman lo mismo que gold.
#           5) trip_id unico y sin nulos en campos criticos de gold_trips_clean.
#           6) audit_file_inventory sin file_path duplicados (idempotencia).
# ******************************************************************************
def run_integrity_checks(spark: SparkSession, config: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    gold_tbl = _fqn(config, "gold_trips_clean", "gold_trips_clean")
    daily_tbl = _fqn(config, "gold_daily_revenue", "gold_daily_revenue")
    loc_tbl = _fqn(config, "gold_location_performance", "gold_location_performance")
    silver_val_tbl = _fqn(config, "silver_trips_validated", "silver_trips_validated")
    bronze_tbl = _fqn(config, "bronze_trips_reconstructed", "bronze_trips_reconstructed")
    rejected_tbl = _fqn(config, "quality_rejected_records", "quality_rejected_records")
    metrics_tbl = _fqn(config, "quality_metrics_summary", "quality_metrics_summary")
    inventory_tbl = _fqn(config, "audit_file_inventory", "audit_file_inventory")

    # Una sola pasada sobre gold_trips_clean para conteo, unicidad y nulos criticos.
    gold_stats = (
        spark.table(gold_tbl)
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("trip_id").alias("distinct_trip_id"),
            F.sum(
                F.when(
                    F.col("trip_id").isNull()
                    | F.col("service_type").isNull()
                    | F.col("pickup_datetime").isNull()
                    | F.col("dropoff_datetime").isNull()
                    | F.col("total_amount").isNull(),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias("null_critical"),
        )
        .collect()[0]
    )
    gold_rows = int(gold_stats["rows"])

    silver_rows = spark.table(silver_val_tbl).count()
    bronze_rows = spark.table(bronze_tbl).count()
    rejected_rows = spark.table(rejected_tbl).count()

    metrics = (
        spark.table(metrics_tbl)
        .agg(
            F.sum("total_records").alias("total"),
            F.sum("valid_records").alias("valid"),
            F.sum("rejected_records").alias("rejected"),
        )
        .collect()[0]
    )
    daily_sum = int(spark.table(daily_tbl).agg(F.sum("total_trips")).collect()[0][0] or 0)
    loc_sum = int(spark.table(loc_tbl).agg(F.sum("total_trips")).collect()[0][0] or 0)

    inv = spark.table(inventory_tbl)
    inv_rows = inv.count()
    inv_distinct = inv.select("file_path").distinct().count()

    m_total = int(metrics["total"] or 0)
    m_valid = int(metrics["valid"] or 0)
    m_rejected = int(metrics["rejected"] or 0)

    def check(ok: bool, detail: str) -> Dict[str, Any]:
        return {"passed": bool(ok), "detail": detail}

    return {
        "C1_gold_equals_silver_validated": check(
            gold_rows == silver_rows,
            f"gold_trips_clean={gold_rows:,} | silver_trips_validated={silver_rows:,}",
        ),
        "C2_bronze_equals_valid_plus_rejected": check(
            bronze_rows == silver_rows + rejected_rows,
            f"bronze={bronze_rows:,} | validados={silver_rows:,} + rechazados={rejected_rows:,}",
        ),
        "C3_metrics_summary_balanced": check(
            m_total == bronze_rows and m_total == m_valid + m_rejected,
            f"total={m_total:,} | validos={m_valid:,} + rechazados={m_rejected:,} | bronze={bronze_rows:,}",
        ),
        "C4_gold_aggregates_match_gold": check(
            gold_rows == daily_sum == loc_sum,
            f"gold={gold_rows:,} | daily_revenue={daily_sum:,} | location_performance={loc_sum:,}",
        ),
        "C5_trip_id_unique_and_no_null_critical": check(
            gold_rows == int(gold_stats["distinct_trip_id"]) and int(gold_stats["null_critical"] or 0) == 0,
            f"trip_id distintos={int(gold_stats['distinct_trip_id']):,} | nulos criticos={int(gold_stats['null_critical'] or 0)}",
        ),
        "C6_inventory_without_duplicates": check(
            inv_rows == inv_distinct,
            f"filas={inv_rows} | file_path distintos={inv_distinct}",
        ),
    }
# ******************************************************************************


# ******************************************************************************
# FUNCION: run_verification_queries
# QUE HACE: Ejecuta en Spark SQL las 3 consultas obligatorias del PDF sobre la
#           base de datos cargada. Devuelve los DataFrames (para display() en el
#           notebook) y sus filas en formato JSON (evidencia para el informe).
#           Los resultados son pequenos (3, ~11 y 20 filas), por eso se usa collect().
# ******************************************************************************
def run_verification_queries(
    spark: SparkSession, config: Dict[str, Any]
) -> Tuple[Dict[str, DataFrame], Dict[str, list]]:
    db = f"{config['databricks']['catalog']}.{config['databricks']['schema']}"
    dataframes: Dict[str, DataFrame] = {}
    evidence: Dict[str, list] = {}
    for name, sql_text in PHASE7_VERIFICATION_QUERIES.items():
        df = spark.sql(sql_text.format(db=db))
        dataframes[name] = df
        evidence[name] = [
            {k: _json_safe(v) for k, v in row.asDict().items()} for row in df.collect()
        ]
    return dataframes, evidence
# ******************************************************************************


# ******************************************************************************
# FUNCION: save_load_verification_idempotent
# QUE HACE: Guarda una fila por tabla destino en audit_load_verification.
#           Primera corrida: crea la tabla. Siguientes corridas: Delta MERGE por
#           table_name, asi re-ejecutar la Fase 7 actualiza sin duplicar filas.
# ******************************************************************************
def save_load_verification_idempotent(
    spark: SparkSession, config: Dict[str, Any], records: list
) -> DataFrame:
    from delta.tables import DeltaTable  # Import local: solo existe en Databricks/Delta.

    full_table = _fqn(config, "audit_load_verification", "audit_load_verification")
    df_new = spark.createDataFrame(records, schema=AUDIT_LOAD_VERIFICATION_SCHEMA)

    if not spark.catalog.tableExists(full_table):
        df_new.write.format("delta").mode("overwrite").saveAsTable(full_table)
    else:
        (
            DeltaTable.forName(spark, full_table).alias("target")
            .merge(df_new.alias("source"), "target.table_name = source.table_name")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    logger.info("Evidencia de carga guardada de forma idempotente: %s", full_table)
    return spark.table(full_table)
# ******************************************************************************


# ******************************************************************************
# FUNCION: run_phase7_database_load
# QUE HACE: Motor completo de la Fase 7. Sobre la base de datos destino
#           (Delta Lake en Unity Catalog):
#           1) Verifica que existan las 6 tablas obligatorias, en formato Delta,
#              con sus columnas obligatorias, filas, particiones y version.
#           2) Registra la descripcion de cada tabla en el catalogo.
#           3) Ejecuta 6 controles de integridad entre capas.
#           4) Ejecuta las 3 consultas SQL obligatorias del PDF.
#           5) Guarda la evidencia en audit_load_verification (Delta MERGE) y en
#              un manifiesto JSON + resultados de consultas en audit/.
# ******************************************************************************
def run_phase7_database_load(
    spark: SparkSession,
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[DataFrame, Dict[str, DataFrame], Dict[str, Any]]:
    verified_at = datetime.now(timezone.utc)

    # 1) Inspeccion de las 6 tablas obligatorias
    records = []
    for table_key, (expected_cols, _) in PHASE7_REQUIRED_TABLES.items():
        full_table = _fqn(config, table_key, table_key)
        records.append(
            inspect_target_table(spark, table_key, full_table, expected_cols, process_id, verified_at)
        )
        logger.info("Tabla verificada: %s -> %s", full_table, records[-1]["load_status"])

    # 2) Documentacion de las tablas en el catalogo
    register_table_comments(spark, config)

    # 3) Controles de integridad (solo si todas las tablas existen)
    all_loaded = all(r["load_status"] == "LOADED_OK" for r in records)
    checks = run_integrity_checks(spark, config) if all_loaded else {}

    # 4) Consultas SQL obligatorias
    query_dfs, query_evidence = run_verification_queries(spark, config) if all_loaded else ({}, {})

    # 5) Evidencia persistente
    df_verification = save_load_verification_idempotent(spark, config, records)

    audit_dir = Path(config["databricks"]["volume_base_path"]) / config.get("paths", {}).get("audit", "audit")
    audit_dir.mkdir(parents=True, exist_ok=True)

    queries_path = audit_dir / f"phase7_sql_results_{process_id}.json"
    queries_path.write_text(json.dumps(query_evidence, indent=2, ensure_ascii=False), encoding="utf-8")

    summary: Dict[str, Any] = {
        "process_id": process_id,
        "executed_utc": verified_at.isoformat(),
        "database_engine": "Delta Lake (Unity Catalog)",
        "target_schema": f"{config['databricks']['catalog']}.{config['databricks']['schema']}",
        "required_tables": len(records),
        "tables_loaded_ok": sum(1 for r in records if r["load_status"] == "LOADED_OK"),
        "tables_status": {r["table_name"]: r["load_status"] for r in records},
        "tables_row_count": {r["table_name"]: r["row_count"] for r in records},
        "integrity_checks": checks,
        "all_checks_passed": bool(checks) and all(c["passed"] for c in checks.values()),
        "verification_queries_rows": {k: len(v) for k, v in query_evidence.items()},
        "sql_results_path": str(queries_path),
    }

    manifest_path = audit_dir / f"phase7_manifest_{process_id}.json"
    manifest_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    summary["manifest_path"] = str(manifest_path)
    logger.info("Manifiesto Fase 7 guardado en: %s", manifest_path)

    return df_verification, query_dfs, summary
# ******************************************************************************
