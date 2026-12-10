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