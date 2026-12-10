"""Motor de Validacion de Calidad de Datos (Fase 5 - PySpark / Databricks Serverless)."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logger = logging.getLogger(__name__)
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

QUALITY_REJECTED_COLUMNS = [
    "process_id",
    "trip_id",
    "service_type",
    "source_file",
    "rejection_stage",
    "rejection_rule",
    "rejection_column",
    "original_value",
    "technical_reason",
    "business_reason",
    "rejected_at",
]

QUALITY_METRICS_COLUMNS = [
    "process_id",
    "service_type",
    "year",
    "month",
    "total_records",
    "valid_records",
    "rejected_records",
    "duplicate_records",
    "null_critical_records",
    "suspicious_records",
    "quality_percentage",
    "processed_at",
]

QUALITY_METRICS_SCHEMA = StructType([
    StructField("process_id", StringType(), False),
    StructField("service_type", StringType(), False),
    StructField("year", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("total_records", LongType(), False),
    StructField("valid_records", LongType(), False),
    StructField("rejected_records", LongType(), False),
    StructField("duplicate_records", LongType(), False),
    StructField("null_critical_records", LongType(), False),
    StructField("suspicious_records", LongType(), False),
    StructField("quality_percentage", DoubleType(), False),
    StructField("processed_at", TimestampType(), False),
])


def _fqn(config: Dict[str, Any], table_key: str, default_name: str) -> str:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    table_name = config.get("tables", {}).get(table_key, default_name)
    return f"{catalog}.{schema}.{table_name}"


def _audit_dir(config: Dict[str, Any]) -> Path:
    paths_cfg = config.get("paths", {})
    if "audit" in paths_cfg:
        return Path(paths_cfg["audit"])
    base = paths_cfg.get("volume_base", "/Volumes/workspace/nyc_taxi_etl/etl_data")
    return Path(base) / "audit"


def run_phase5_quality_validation(
    spark: SparkSession,
    config: Dict[str, Any],
    repo_root: Path,
    process_id: str,
) -> Tuple[DataFrame, DataFrame, DataFrame, Dict[str, Any]]:
    """Ejecuta la Fase 5: valida calidad, consolida rechazos y genera metricas."""
    p5_cfg = config.get("phase5_quality", {})
    rules_path = repo_root / p5_cfg.get("rules_file", "metadata/business_rules.json")
    rules_cfg = json.loads(rules_path.read_text(encoding="utf-8"))

    t = rules_cfg["thresholds"]
    rules_meta = rules_cfg["rules"]
    critical_cols = rules_cfg["critical_not_null_columns"]
    valid_services = rules_cfg["valid_services"]

    # Tablas origen y destino
    bronze_tbl = _fqn(config, "bronze_trips_reconstructed", "bronze_trips_reconstructed")
    inv_tbl = _fqn(config, "audit_file_inventory", "audit_file_inventory")
    silver_in_tbl = _fqn(config, "silver_trips_transformed", "silver_trips_transformed")
    q_f4_tbl = _fqn(config, "quarantine_transform_rejected", "quarantine_transform_rejected")

    silver_val_tbl = _fqn(config, "silver_trips_validated", "silver_trips_validated")
    q_all_tbl = _fqn(config, "quality_rejected_records", "quality_rejected_records")
    metrics_tbl = _fqn(config, "quality_metrics_summary", "quality_metrics_summary")

    df_silver_in = spark.table(silver_in_tbl)
    now_utc = datetime.now(timezone.utc)

    # 1) Condiciones de reglas de calidad (orden deterministico de precedencia)
    null_critical_expr = F.lit(False)
    null_col_expr = F.lit(None).cast("string")
    for c in critical_cols:
        null_critical_expr = null_critical_expr | F.col(c).isNull()
        null_col_expr = F.when(null_col_expr.isNull() & F.col(c).isNull(), F.lit(c)).otherwise(null_col_expr)

    cond_part_integrity = (
        F.col("year").isNull()
        | F.col("month").isNull()
        | (~F.col("service_type").isin(valid_services))
    )
    cond_invalid_dates = (
        (F.col("pickup_datetime") > F.col("dropoff_datetime"))
        | (F.col("pickup_datetime") > F.current_timestamp())
    )
    cond_part_mismatch = (
        (F.year("pickup_datetime") != F.col("year"))
        | (F.month("pickup_datetime") != F.col("month"))
    )
    cond_invalid_dist = (
        (F.col("trip_distance") <= F.lit(t["min_trip_distance"]))
        | (F.col("trip_distance") > F.lit(t["max_trip_distance"]))
    )
    cond_invalid_dur = (
        F.col("trip_duration_minutes").isNull()
        | (F.col("trip_duration_minutes") <= F.lit(t["min_duration_minutes"]))
        | (F.col("trip_duration_minutes") > F.lit(t["max_duration_minutes"]))
    )
    cond_invalid_amt = (
        (F.col("total_amount") <= F.lit(t["min_total_amount"]))
        | (F.col("total_amount") > F.lit(t["max_total_amount"]))
    )
    cond_outlier = (
        (F.col("average_speed_mph") > F.lit(t["max_average_speed_mph"]))
        | (F.col("tip_percentage") > F.lit(t["max_tip_percentage"]))
    )

    df_evaluated = (
        df_silver_in
        .withColumn(
            "_f5_rule",
            F.when(null_critical_expr, F.lit("Q01_NULL_CRITICAL"))
            .when(cond_part_integrity, F.lit("Q02_INVALID_PARTITION_INTEGRITY"))
            .when(cond_invalid_dates, F.lit("Q03_INVALID_DATE_RANGE"))
            .when(cond_part_mismatch, F.lit("Q04_PARTITION_DATE_MISMATCH"))
            .when(cond_invalid_dist, F.lit("Q05_INVALID_DISTANCE"))
            .when(cond_invalid_dur, F.lit("Q06_INVALID_DURATION"))
            .when(cond_invalid_amt, F.lit("Q07_INVALID_AMOUNT"))
            .when(cond_outlier, F.lit("Q08_OUTLIER_SPEED_OR_TIP"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "_f5_col",
            F.when(F.col("_f5_rule") == "Q01_NULL_CRITICAL", null_col_expr)
            .when(F.col("_f5_rule") == "Q02_INVALID_PARTITION_INTEGRITY", F.lit("service_type/year/month"))
            .when(F.col("_f5_rule") == "Q03_INVALID_DATE_RANGE", F.lit("pickup_datetime/dropoff_datetime"))
            .when(F.col("_f5_rule") == "Q04_PARTITION_DATE_MISMATCH", F.lit("pickup_datetime"))
            .when(F.col("_f5_rule") == "Q05_INVALID_DISTANCE", F.lit("trip_distance"))
            .when(F.col("_f5_rule") == "Q06_INVALID_DURATION", F.lit("trip_duration_minutes"))
            .when(F.col("_f5_rule") == "Q07_INVALID_AMOUNT", F.lit("total_amount"))
            .when(F.col("_f5_rule") == "Q08_OUTLIER_SPEED_OR_TIP", F.lit("average_speed_mph/tip_percentage"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "_f5_val",
            F.when(F.col("_f5_rule") == "Q01_NULL_CRITICAL", F.lit("NULL"))
            .when(F.col("_f5_rule") == "Q02_INVALID_PARTITION_INTEGRITY", F.concat_ws("/", F.col("service_type"), F.col("year"), F.col("month")))
            .when(F.col("_f5_rule") == "Q03_INVALID_DATE_RANGE", F.concat_ws(" -> ", F.col("pickup_datetime").cast("string"), F.col("dropoff_datetime").cast("string")))
            .when(F.col("_f5_rule") == "Q04_PARTITION_DATE_MISMATCH", F.concat_ws(" vs ", F.col("pickup_datetime").cast("string"), F.concat_ws("-", F.col("year"), F.col("month"))))
            .when(F.col("_f5_rule") == "Q05_INVALID_DISTANCE", F.col("trip_distance").cast("string"))
            .when(F.col("_f5_rule") == "Q06_INVALID_DURATION", F.col("trip_duration_minutes").cast("string"))
            .when(F.col("_f5_rule") == "Q07_INVALID_AMOUNT", F.col("total_amount").cast("string"))
            .when(F.col("_f5_rule") == "Q08_OUTLIER_SPEED_OR_TIP", F.concat_ws(" | ", F.col("average_speed_mph").cast("string"), F.col("tip_percentage").cast("string")))
            .otherwise(F.lit(None).cast("string")),
        )
    )

    # 2) Persistir registros VALIDOS en silver_trips_validated
    df_valid = (
        df_evaluated
        .filter(F.col("_f5_rule").isNull())
        .drop("_f5_rule", "_f5_col", "_f5_val")
        .withColumn("quality_status", F.lit("VALID"))
    )
    (
        df_valid.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("maxRecordsPerFile", int(p5_cfg.get("max_records_per_file", 1000000)))
        .partitionBy("service_type", "year", "month")
        .saveAsTable(silver_val_tbl)
    )
    logger.info("Tabla Silver validada guardada de forma idempotente: %s", silver_val_tbl)

    # 3) Construir rechazados de Fase 5 y consolidar con Fase 4 en quality_rejected_records
    tech_reason_expr = F.lit("Regla de calidad incumplida")
    biz_reason_expr = F.lit("Registro excluido por control de calidad Fase 5")
    for rule_code, meta in rules_meta.items():
        tech_reason_expr = F.when(F.col("_f5_rule") == rule_code, F.lit(meta["technical_reason"])).otherwise(tech_reason_expr)
        biz_reason_expr = F.when(F.col("_f5_rule") == rule_code, F.lit(meta["business_reason"])).otherwise(biz_reason_expr)

    df_f5_rejected = (
        df_evaluated
        .filter(F.col("_f5_rule").isNotNull())
        .select(
            F.lit(process_id).cast("string").alias("process_id"),
            F.col("trip_id").cast("string").alias("trip_id"),
            F.col("service_type").cast("string").alias("service_type"),
            F.col("source_file").cast("string").alias("source_file"),
            F.lit("FASE_5_CALIDAD").cast("string").alias("rejection_stage"),
            F.col("_f5_rule").cast("string").alias("rejection_rule"),
            F.col("_f5_col").cast("string").alias("rejection_column"),
            F.col("_f5_val").cast("string").alias("original_value"),
            tech_reason_expr.cast("string").alias("technical_reason"),
            biz_reason_expr.cast("string").alias("business_reason"),
            F.lit(now_utc).cast("timestamp").alias("rejected_at"),
        )
    )

    df_f4_rejected = spark.table(q_f4_tbl).select(*QUALITY_REJECTED_COLUMNS)
    df_rejected_all = df_f4_rejected.unionByName(df_f5_rejected)

    (
        df_rejected_all.coalesce(int(p5_cfg.get("rejected_coalesce_partitions", 8)))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(q_all_tbl)
    )
    logger.info("Tabla consolidada de rechazados guardada: %s", q_all_tbl)

    # Releer tablas persistidas para calculos exactos y consistentes
    df_valid_saved = spark.table(silver_val_tbl)
    df_rej_saved = spark.table(q_all_tbl)

    # 4) Construir quality_metrics_summary por (service_type, year, month)
    df_bronze_agg = (
        spark.table(bronze_tbl)
        .groupBy("service_type", "year", "month")
        .agg(F.count("*").alias("total_records"))
    )
    df_valid_agg = (
        df_valid_saved
        .groupBy("service_type", "year", "month")
        .agg(F.count("*").alias("valid_records"))
    )
    df_susp_agg = (
        df_silver_in
        .groupBy("service_type", "year", "month")
        .agg(F.sum(F.when(F.col("is_suspicious_trip") == True, F.lit(1)).otherwise(F.lit(0))).alias("suspicious_records"))
    )

    # Enriquecer rechazados con (year, month) desde audit_file_inventory
    df_inv_map = (
        spark.table(inv_tbl)
        .select(
            F.col("file_name").alias("_inv_file"),
            F.col("partition_year").cast("int").alias("year"),
            F.col("partition_month").cast("int").alias("month"),
        )
        .dropDuplicates(["_inv_file"])
    )
    df_rej_agg = (
        df_rej_saved
        .join(df_inv_map, df_rej_saved["source_file"] == df_inv_map["_inv_file"], "left")
        .groupBy("service_type", "year", "month")
        .agg(
            F.count("*").alias("rejected_records"),
            F.sum(F.when(F.col("rejection_rule") == "T07_TECHNICAL_DUPLICATE", F.lit(1)).otherwise(F.lit(0))).alias("duplicate_records"),
            F.sum(F.when(F.col("rejection_rule") == "Q01_NULL_CRITICAL", F.lit(1)).otherwise(F.lit(0))).alias("null_critical_records"),
        )
    )

    df_metrics = (
        df_bronze_agg
        .join(df_valid_agg, ["service_type", "year", "month"], "left")
        .join(df_rej_agg, ["service_type", "year", "month"], "left")
        .join(df_susp_agg, ["service_type", "year", "month"], "left")
        .select(
            F.lit(process_id).cast("string").alias("process_id"),
            F.col("service_type").cast("string").alias("service_type"),
            F.col("year").cast("int").alias("year"),
            F.col("month").cast("int").alias("month"),
            F.coalesce(F.col("total_records"), F.lit(0)).cast("long").alias("total_records"),
            F.coalesce(F.col("valid_records"), F.lit(0)).cast("long").alias("valid_records"),
            F.coalesce(F.col("rejected_records"), F.lit(0)).cast("long").alias("rejected_records"),
            F.coalesce(F.col("duplicate_records"), F.lit(0)).cast("long").alias("duplicate_records"),
            F.coalesce(F.col("null_critical_records"), F.lit(0)).cast("long").alias("null_critical_records"),
            F.coalesce(F.col("suspicious_records"), F.lit(0)).cast("long").alias("suspicious_records"),
            F.when(
                F.coalesce(F.col("total_records"), F.lit(0)) > 0,
                F.round((F.coalesce(F.col("valid_records"), F.lit(0)) / F.col("total_records")) * 100.0, 2),
            ).otherwise(F.lit(0.0)).cast("double").alias("quality_percentage"),
            F.lit(now_utc).cast("timestamp").alias("processed_at"),
        )
        .orderBy("year", "month", "service_type")
    )

    (
        df_metrics.coalesce(int(p5_cfg.get("summary_coalesce_partitions", 1)))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(metrics_tbl)
    )
    logger.info("Tabla de metricas de calidad guardada: %s", metrics_tbl)

    df_metrics_saved = spark.table(metrics_tbl)

    # 5) Conciliacion y manifiesto JSON en data/audit/
    bronze_count = spark.table(bronze_tbl).count()
    valid_count = df_valid_saved.count()
    rejected_count = df_rej_saved.count()
    reconciliation_exact = bronze_count == (valid_count + rejected_count)

    summary = {
        "process_id": process_id,
        "executed_utc": now_utc.isoformat(),
        "bronze_records": bronze_count,
        "silver_validated_records": valid_count,
        "quality_rejected_records": rejected_count,
        "reconciliation_exact": reconciliation_exact,
        "global_quality_percentage": round((valid_count / bronze_count) * 100.0, 2) if bronze_count else 0.0,
        "silver_validated_table": silver_val_tbl,
        "rejected_table": q_all_tbl,
        "metrics_table": metrics_tbl,
    }

    audit_dir = _audit_dir(config)
    audit_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = audit_dir / f"phase5_manifest_{process_id}.json"
    manifest_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    summary["manifest_path"] = str(manifest_path)

    return df_valid_saved, df_rej_saved, df_metrics_saved, summary