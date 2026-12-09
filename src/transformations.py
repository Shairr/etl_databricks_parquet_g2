# ******************************************************************************
# MODULO: src/transformations.py
# DESCRIPCION: Motor de la Fase 4 (Transformacion de Datos). Parte de la tabla
#              Delta bronze_trips_reconstructed (23 columnas canonicas), valida
#              el linaje contra audit_file_inventory y audit_schema_diagnosis,
#              normaliza columnas e importes, elimina duplicados tecnicos sin
#              descarte silencioso, calcula los 7 campos derivados minimos y las
#              9 reglas de viaje sospechoso, separa importes negativos hacia
#              quarantine_transform_rejected (11 columnas compatibles con Fase 5)
#              y persiste silver_trips_transformed particionada de forma
#              idempotente y 100% compatible con Databricks Serverless.
# ******************************************************************************

# ==============================================================================
# IMPORTACION DE LIBRERIAS Y SU FUNCION
# ==============================================================================
import json                               # Serializa los manifiestos y resumenes JSON en data/audit/ y data/quarantine/.
from functools import reduce              # Combina condiciones booleanas de columnas monetarias negativas en una expresion Spark.
from pathlib import Path                  # Maneja rutas de escritura en el Unity Catalog Volume (/Volumes/...).
from typing import Any, Dict, List, Tuple # Anotaciones de tipo para documentar entradas y salidas de cada funcion.

from pyspark.sql import DataFrame, SparkSession  # Sesion de Spark y DataFrames distribuidos (100% PySpark, sin Pandas).
from pyspark.sql import functions as F    # Funciones distribuidas de Spark (round, unix_timestamp, sha2, when, array_join).
from pyspark.sql.types import (           # Tipos explicitos de Spark para definir el esquema de rechazos de Fase 4.
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window     # Define particiones de ventana para deduplicacion tecnica deterministica.

from src.utils import get_logger, utc_now # Reutiliza el logger estructurado y la hora UTC de src/utils.py.

# Logger propio del modulo de transformacion (Fase 4)
logger = get_logger("src.transformations")

# ******************************************************************************
# CONSTANTE: CANONICAL_BRONZE_COLUMNS
# QUE HACE: Lista ordenada de las 23 columnas canonicas producidas por Bronze
#           para aplicar lectura selectiva (Column Pruning) al leer la tabla.
# ******************************************************************************
CANONICAL_BRONZE_COLUMNS = (
    "trip_id",
    "service_type",
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
    "fare_amount",
    "extra_amount",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "year",
    "month",
    "source_file",
    "ingestion_timestamp",
    "quality_status",
)
# ******************************************************************************


# ******************************************************************************
# CONSTANTE: REQUIRED_DERIVED_COLUMNS
# QUE HACE: Define los 7 campos derivados minimos exigidos por la Fase 4 del
#           enunciado (PDF pag. 8) que deben existir en el dataset transformado.
# ******************************************************************************
REQUIRED_DERIVED_COLUMNS = (
    "trip_duration_minutes",
    "average_speed_mph",
    "fare_per_mile",
    "tip_percentage",
    "is_airport_trip",
    "is_suspicious_trip",
    "processing_date",
)
# ******************************************************************************


# ******************************************************************************
# CONSTANTE: PHASE4_REJECTED_SCHEMA
# QUE HACE: Define el esquema explicito de exactamente las 11 columnas exigidas
#           por quality_rejected_records (PDF pags. 8-9), permitiendo que la
#           Fase 5 consolide los rechazos de Fase 4 y Fase 5 mediante UNION ALL.
# ******************************************************************************
PHASE4_REJECTED_SCHEMA = StructType(
    [
        StructField("process_id", StringType(), False),
        StructField("trip_id", StringType(), False),
        StructField("service_type", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("rejection_stage", StringType(), False),
        StructField("rejection_rule", StringType(), False),
        StructField("rejection_column", StringType(), False),
        StructField("original_value", StringType(), True),
        StructField("technical_reason", StringType(), False),
        StructField("business_reason", StringType(), False),
        StructField("rejected_at", TimestampType(), False),
    ]
)
# ******************************************************************************


# ******************************************************************************
# FUNCION: validate_lineage_against_audit
# QUE HACE: Cumple la Regla T09 verificando el linaje de bronze_trips_reconstructed
#           frente a las tablas de auditoria audit_file_inventory (Fase 1) y
#           audit_schema_diagnosis (Fases 2 y 3). Comprueba que ningun archivo
#           no registrado o marcado NOT_RECOVERABLE haya ingresado a Bronze.
# ******************************************************************************
def validate_lineage_against_audit(
    spark: SparkSession,
    df_bronze: DataFrame,
    config: Dict[str, Any],
) -> Dict[str, Any]:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    inv_table = f"{catalog}.{schema}.{config['tables']['audit_file_inventory']}"
    diag_table = f"{catalog}.{schema}.{config['tables']['audit_schema_diagnosis']}"

    df_inv = spark.table(inv_table).select("file_name", "read_status")
    df_diag = spark.table(diag_table).select("file_name", "is_recoverable", "recovery_category")

    inv_files = {r["file_name"] for r in df_inv.collect()}
    recoverable_files = {
        r["file_name"] for r in df_diag.filter(F.col("is_recoverable") == True).collect()
    }
    bronze_files = {
        r["source_file"] for r in df_bronze.select("source_file").distinct().collect()
    }

    unregistered = sorted(bronze_files - recoverable_files)
    lineage_info = {
        "audit_inventory_total_files": len(inv_files),
        "audit_diagnosis_recoverable_files": len(recoverable_files),
        "bronze_distinct_source_files": len(bronze_files),
        "unregistered_source_files": unregistered,
        "lineage_valid": len(unregistered) == 0,
    }

    if unregistered:
        logger.warning(
            "Alerta de linaje: archivos en Bronze sin respaldo recuperable en audit_schema_diagnosis: %s",
            unregistered,
        )
    else:
        logger.info(
            "Linaje validado contra audit_file_inventory y audit_schema_diagnosis (%d archivos fuente).",
            len(bronze_files),
        )
    return lineage_info
# ******************************************************************************


# ******************************************************************************
# FUNCION: normalize_columns_and_types
# QUE HACE: Cumple las Transformaciones #1, #2, #5 y #9-#12 (Regla T01).
#           Estandariza nombres de columnas a snake_case minusculas, asegura
#           tipos TIMESTAMP en fechas e INT en particiones, y redondea las 8
#           columnas monetarias a la escala definida en etl_config.yaml
#           preservando NULL controlado (principio ausencia != cero).
# ******************************************************************************
def normalize_columns_and_types(df: DataFrame, config: Dict[str, Any]) -> DataFrame:
    p4_cfg = config["phase4_transformations"]
    scale = int(p4_cfg.get("monetary_decimal_scale", 2))
    monetary_cols: List[str] = list(p4_cfg["monetary_columns"])

    # Transformacion #1: garantizar nombres normalizados en snake_case minusculas
    df_norm = df.toDF(*[c.strip().lower() for c in df.columns])

    # Transformacion #2 y #9-#12: asegurar tipos exactos en fechas y campos de trazabilidad
    df_norm = (
        df_norm.withColumn("service_type", F.lower(F.trim(F.col("service_type"))).cast("string"))
        .withColumn("pickup_datetime", F.col("pickup_datetime").cast("timestamp"))
        .withColumn("dropoff_datetime", F.col("dropoff_datetime").cast("timestamp"))
        .withColumn("ingestion_timestamp", F.col("ingestion_timestamp").cast("timestamp"))
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
    )

    # Transformacion #5: normalizacion monetaria preservando NULL (ausencia != cero)
    for col_name in monetary_cols:
        if col_name in df_norm.columns:
            df_norm = df_norm.withColumn(
                col_name,
                F.when(
                    F.col(col_name).isNotNull(),
                    F.round(F.col(col_name).cast("double"), scale),
                ).otherwise(F.lit(None).cast("double")),
            )

    return df_norm
# ******************************************************************************


# ******************************************************************************
# FUNCION: deduplicate_technical_records
# QUE HACE: Cumple las Transformaciones #7 y #8 (Reglas T06 y T07). Recalcula
#           un identificador unico deterministico trip_id (SHA-256 sobre la
#           clave operacional parametrizada) y separa duplicados tecnicos
#           mediante row_number() sin descartes silenciosos:
#           - rn == 1 -> registros unicos que continuan la transformacion.
#           - rn > 1  -> duplicados aislados con el esquema de 11 columnas.
# ******************************************************************************
def deduplicate_technical_records(
    df: DataFrame,
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[DataFrame, DataFrame]:
    dedup_cols: List[str] = list(config["phase4_transformations"]["dedup_key_columns"])
    rejected_ts = utc_now()

    # Regla T06: trip_id SHA-256 deterministico sobre la clave operacional
    df_keyed = df.withColumn(
        "trip_id",
        F.sha2(
            F.concat_ws(
                "|",
                *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in dedup_cols],
            ),
            256,
        ),
    )

    # Regla T07: ventana deterministica para separar el registro sobreviviente de sus duplicados
    dedup_window = Window.partitionBy(*dedup_cols).orderBy(
        F.col("source_file").asc(),
        F.col("ingestion_timestamp").asc(),
    )
    df_ranked = df_keyed.withColumn("_dedup_rn", F.row_number().over(dedup_window))

    df_unique = df_ranked.filter(F.col("_dedup_rn") == 1).drop("_dedup_rn")

    df_dup_rejected = (
        df_ranked.filter(F.col("_dedup_rn") > 1)
        .select(
            F.lit(process_id).cast("string").alias("process_id"),
            F.col("trip_id").cast("string").alias("trip_id"),
            F.col("service_type").cast("string").alias("service_type"),
            F.col("source_file").cast("string").alias("source_file"),
            F.lit("Fase 4 - Transformacion").cast("string").alias("rejection_stage"),
            F.lit("T07_TECHNICAL_DUPLICATE").cast("string").alias("rejection_rule"),
            F.lit("trip_id").cast("string").alias("rejection_column"),
            F.col("trip_id").cast("string").alias("original_value"),
            F.lit(
                "Registro duplicado tecnico detectado por clave compuesta operacional (rn > 1)."
            )
            .cast("string")
            .alias("technical_reason"),
            F.lit(
                "Evitar doble contabilizacion de viajes e ingresos en Silver y Gold."
            )
            .cast("string")
            .alias("business_reason"),
            F.lit(rejected_ts).cast("timestamp").alias("rejected_at"),
        )
    )

    return df_unique, df_dup_rejected
# ******************************************************************************


# ******************************************************************************
# FUNCION: compute_derived_metrics
# QUE HACE: Cumple las Transformaciones #3 y #4 y genera los campos derivados
#           minimos de negocio (Reglas T02, T03 y T04): trip_duration_minutes,
#           average_speed_mph, fare_per_mile, tip_percentage, is_airport_trip y
#           processing_date. Protege todas las divisiones contra denominador <= 0
#           preservando NULL controlado.
# ******************************************************************************
def compute_derived_metrics(df: DataFrame, config: Dict[str, Any]) -> DataFrame:
    p4_cfg = config["phase4_transformations"]
    airport_ids: List[int] = [int(z) for z in p4_cfg.get("airport_location_ids", [1, 132, 138])]
    proc_date = utc_now().date()

    # Duracion exacta en segundos antes del redondeo para evitar distorsion en velocidad
    duration_sec = F.unix_timestamp(F.col("dropoff_datetime")) - F.unix_timestamp(
        F.col("pickup_datetime")
    )

    df_derived = (
        df.withColumn(
            "trip_duration_minutes",
            F.when(
                F.col("pickup_datetime").isNotNull() & F.col("dropoff_datetime").isNotNull(),
                F.round(duration_sec / F.lit(60.0), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "average_speed_mph",
            F.when(
                (duration_sec > 0) & (F.col("trip_distance") > 0),
                F.round(F.col("trip_distance") / (duration_sec / F.lit(3600.0)), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "fare_per_mile",
            F.when(
                (F.col("trip_distance") > 0) & F.col("fare_amount").isNotNull(),
                F.round(F.col("fare_amount") / F.col("trip_distance"), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "tip_percentage",
            F.when(
                (F.col("fare_amount") > 0) & F.col("tip_amount").isNotNull(),
                F.round((F.col("tip_amount") / F.col("fare_amount")) * F.lit(100.0), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "is_airport_trip",
            F.coalesce(
                F.col("pickup_location_id").isin(airport_ids)
                | F.col("dropoff_location_id").isin(airport_ids)
                | (F.coalesce(F.col("airport_fee"), F.lit(0.0)) > F.lit(0.0)),
                F.lit(False),
            ).cast("boolean"),
        )
        .withColumn("processing_date", F.lit(proc_date).cast("date"))
    )

    return df_derived
# ******************************************************************************


# ******************************************************************************
# FUNCION: flag_suspicious_trips
# QUE HACE: Cumple la Regla T08 evaluando exactamente las 9 condiciones de viaje
#           sospechoso exigidas en la Fase 4 del PDF (pag. 8) con umbrales
#           leidos desde config/etl_config.yaml. Genera is_suspicious_trip
#           (BOOLEAN no nulo) y suspicious_reasons (STRING diagnostico).
# ******************************************************************************
def flag_suspicious_trips(df: DataFrame, config: Dict[str, Any]) -> DataFrame:
    p4_cfg = config["phase4_transformations"]
    max_duration = float(p4_cfg.get("max_trip_duration_minutes", 480.0))
    max_speed = float(p4_cfg.get("max_average_speed_mph", 100.0))
    max_tip_pct = float(p4_cfg.get("max_tip_percentage", 100.0))

    c1_dist_le_0 = F.coalesce(F.col("trip_distance") <= F.lit(0.0), F.lit(False))
    c2_total_le_0 = F.coalesce(F.col("total_amount") <= F.lit(0.0), F.lit(False))
    c3_fare_lt_0 = F.coalesce(F.col("fare_amount") < F.lit(0.0), F.lit(False))
    c4_dur_le_0 = F.coalesce(F.col("trip_duration_minutes") <= F.lit(0.0), F.lit(False))
    c5_dur_gt_max = F.coalesce(F.col("trip_duration_minutes") > F.lit(max_duration), F.lit(False))
    c6_speed_gt_max = F.coalesce(F.col("average_speed_mph") > F.lit(max_speed), F.lit(False))
    c7_tip_gt_max = F.coalesce(F.col("tip_percentage") > F.lit(max_tip_pct), F.lit(False))
    c8_pickup_gt_dropoff = F.coalesce(
        F.col("pickup_datetime") > F.col("dropoff_datetime"), F.lit(False)
    )
    c9_pickup_future = F.coalesce(
        F.col("pickup_datetime") > F.current_timestamp(), F.lit(False)
    )

    is_suspicious_expr = (
        c1_dist_le_0
        | c2_total_le_0
        | c3_fare_lt_0
        | c4_dur_le_0
        | c5_dur_gt_max
        | c6_speed_gt_max
        | c7_tip_gt_max
        | c8_pickup_gt_dropoff
        | c9_pickup_future
    )

    reasons_array = F.array_compact(
        F.array(
            F.when(c1_dist_le_0, F.lit("DIST_LE_ZERO")),
            F.when(c2_total_le_0, F.lit("TOTAL_LE_ZERO")),
            F.when(c3_fare_lt_0, F.lit("FARE_LT_ZERO")),
            F.when(c4_dur_le_0, F.lit("DUR_LE_ZERO")),
            F.when(c5_dur_gt_max, F.lit(f"DUR_GT_{int(max_duration)}")),
            F.when(c6_speed_gt_max, F.lit(f"SPEED_GT_{int(max_speed)}")),
            F.when(c7_tip_gt_max, F.lit(f"TIP_PCT_GT_{int(max_tip_pct)}")),
            F.when(c8_pickup_gt_dropoff, F.lit("PICKUP_GT_DROPOFF")),
            F.when(c9_pickup_future, F.lit("PICKUP_IN_FUTURE")),
        )
    )

    return df.withColumn("is_suspicious_trip", is_suspicious_expr.cast("boolean")).withColumn(
        "suspicious_reasons",
        F.when(F.size(reasons_array) > 0, F.array_join(reasons_array, ";")).otherwise(
            F.lit(None).cast("string")
        ),
    )
# ******************************************************************************


# ******************************************************************************
# FUNCION: separate_negative_monetary_rejections
# QUE HACE: Cumple las Transformaciones #6 y #13 (Reglas T05 y T08). Detecta
#           registros con cualquier importe monetario negativo (< 0), los separa
#           hacia el formato estandar de 11 columnas (T05_NEGATIVE_MONETARY_AMOUNT)
#           con columna y valor original exactos, y actualiza quality_status en
#           los registros sobrevivientes ('SUSPICIOUS' o 'TRANSFORMED_VALID').
# ******************************************************************************
def separate_negative_monetary_rejections(
    df: DataFrame,
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[DataFrame, DataFrame]:
    monetary_cols: List[str] = [
        c for c in config["phase4_transformations"]["monetary_columns"] if c in df.columns
    ]
    rejected_ts = utc_now()

    has_negative_expr = reduce(
        lambda a, b: a | b,
        [F.coalesce(F.col(c) < F.lit(0.0), F.lit(False)) for c in monetary_cols],
    )

    # Identificar la primera columna monetaria negativa y su valor exacto para auditoria
    neg_col_expr = F.lit(None).cast("string")
    neg_val_expr = F.lit(None).cast("string")
    for col_name in reversed(monetary_cols):
        cond = F.coalesce(F.col(col_name) < F.lit(0.0), F.lit(False))
        neg_col_expr = F.when(cond, F.lit(col_name)).otherwise(neg_col_expr)
        neg_val_expr = F.when(cond, F.col(col_name).cast("string")).otherwise(neg_val_expr)

    df_neg_rejected = (
        df.filter(has_negative_expr)
        .select(
            F.lit(process_id).cast("string").alias("process_id"),
            F.col("trip_id").cast("string").alias("trip_id"),
            F.col("service_type").cast("string").alias("service_type"),
            F.col("source_file").cast("string").alias("source_file"),
            F.lit("Fase 4 - Transformacion").cast("string").alias("rejection_stage"),
            F.lit("T05_NEGATIVE_MONETARY_AMOUNT").cast("string").alias("rejection_rule"),
            neg_col_expr.alias("rejection_column"),
            neg_val_expr.alias("original_value"),
            F.lit("Importe monetario estrictamente negativo (< 0) detectado en transformacion.")
            .cast("string")
            .alias("technical_reason"),
            F.lit(
                "Los montos negativos corresponden a ajustes/reembolsos o errores de taximetro "
                "que distorsionan ingresos operativos."
            )
            .cast("string")
            .alias("business_reason"),
            F.lit(rejected_ts).cast("timestamp").alias("rejected_at"),
        )
    )

    df_silver = df.filter(~has_negative_expr).withColumn(
        "quality_status",
        F.when(F.col("is_suspicious_trip") == True, F.lit("SUSPICIOUS"))
        .otherwise(F.lit("TRANSFORMED_VALID"))
        .cast("string"),
    )

    return df_silver, df_neg_rejected
# ******************************************************************************


# ******************************************************************************
# FUNCION: run_phase4_transformations
# QUE HACE: Orquestador principal de la Fase 4. Lee bronze_trips_reconstructed
#           con lectura selectiva, valida el linaje frente a audit_file_inventory
#           y audit_schema_diagnosis, aplica todas las transformaciones (T01-T09)
#           sin usar .cache() ni .rdd (100% compatible con Databricks Serverless),
#           persiste silver_trips_transformed (particionada y con control de
#           archivos pequenos) y quarantine_transform_rejected de forma
#           idempotente, escribe manifiestos JSON en data/audit/ y data/quarantine/
#           y verifica conciliacion exacta Bronze == Silver + Quarantine.
# ******************************************************************************
def run_phase4_transformations(
    spark: SparkSession,
    config: Dict[str, Any],
    process_id: str,
) -> Tuple[DataFrame, DataFrame, Dict[str, Any]]:
    catalog = config["databricks"]["catalog"]
    schema = config["databricks"]["schema"]
    bronze_table = f"{catalog}.{schema}.{config['tables']['bronze_trips_reconstructed']}"
    silver_table = f"{catalog}.{schema}.{config['tables']['silver_trips_transformed']}"
    rejected_table = f"{catalog}.{schema}.{config['tables']['quarantine_transform_rejected']}"

    p4_cfg = config["phase4_transformations"]
    max_records_per_file = int(p4_cfg.get("max_records_per_file", 1000000))
    quarantine_parts = int(p4_cfg.get("quarantine_output_partitions", 4))

    # Lectura selectiva (Column Pruning) de las 23 columnas canonicas desde Bronze
    df_bronze = spark.table(bronze_table).select(*CANONICAL_BRONZE_COLUMNS)
    bronze_count = df_bronze.count()
    logger.info("Registros leidos desde %s: %d", bronze_table, bronze_count)

    # Regla T09: validar linaje frente a tablas de auditoria de Fases 1-3
    lineage_info = validate_lineage_against_audit(spark, df_bronze, config)

    # Cadena declarativa 100% PySpark (sin Pandas, sin .cache(), sin .rdd)
    df_norm = normalize_columns_and_types(df_bronze, config)
    df_unique, df_dup_rejected = deduplicate_technical_records(df_norm, config, process_id)
    df_derived = compute_derived_metrics(df_unique, config)
    df_flagged = flag_suspicious_trips(df_derived, config)
    df_silver_ready, df_neg_rejected = separate_negative_monetary_rejections(
        df_flagged, config, process_id
    )

    df_all_rejected = df_dup_rejected.unionByName(df_neg_rejected)

    # Escritura idempotente y particionada en Silver con control de archivos pequenos
    (
        df_silver_ready.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("maxRecordsPerFile", max_records_per_file)
        .partitionBy("service_type", "year", "month")
        .saveAsTable(silver_table)
    )
    logger.info("Tabla Silver transformada guardada de forma idempotente: %s", silver_table)

    # Escritura idempotente de rechazos Fase 4 con control de numero de archivos
    (
        df_all_rejected.coalesce(quarantine_parts)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(rejected_table)
    )
    logger.info("Tabla de rechazos Fase 4 guardada de forma idempotente: %s", rejected_table)

    # Relectura desde Delta para conteos conciliados exactos (cero re-calculo del DAG)
    df_silver_persisted = spark.table(silver_table)
    df_rejected_persisted = spark.table(rejected_table)

    silver_count = df_silver_persisted.count()
    rejected_count = df_rejected_persisted.count()
    suspicious_count = df_silver_persisted.filter(F.col("is_suspicious_trip") == True).count()

    rule_breakdown = {
        r["rejection_rule"]: int(r["cnt"])
        for r in df_rejected_persisted.groupBy("rejection_rule").agg(F.count("*").alias("cnt")).collect()
    }

    # Guardar resumen JSON en data/quarantine/ y manifiesto en data/audit/
    volume_base = Path(config["databricks"]["volume_base_path"])
    quarantine_dir = volume_base / config["paths"]["quarantine"]
    audit_dir = volume_base / config["paths"]["audit"]
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)

    rejected_summary_payload = {
        "process_id": process_id,
        "executed_utc": utc_now().isoformat(),
        "stage": "Fase 4 - Transformacion",
        "rejected_table": rejected_table,
        "total_rejected_records": rejected_count,
        "rejection_breakdown_by_rule": rule_breakdown,
    }
    q_summary_file = quarantine_dir / f"transform_rejected_summary_{process_id}.json"
    q_summary_file.write_text(
        json.dumps(rejected_summary_payload, indent=2, ensure_ascii=False), encoding="utf-8"
    )

    summary = {
        "process_id": process_id,
        "executed_utc": utc_now().isoformat(),
        "bronze_records": bronze_count,
        "silver_transformed_records": silver_count,
        "rejected_records": rejected_count,
        "reconciliation_exact": (bronze_count == silver_count + rejected_count),
        "suspicious_records_in_silver": suspicious_count,
        "rejection_breakdown_by_rule": rule_breakdown,
        "audit_lineage": lineage_info,
        "silver_table": silver_table,
        "rejected_table": rejected_table,
        "quarantine_summary_path": str(q_summary_file),
    }

    manifest_file = audit_dir / f"phase4_manifest_{process_id}.json"
    manifest_file.write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    logger.info("Manifiesto Fase 4 guardado en: %s", manifest_file)

    return df_silver_persisted, df_rejected_persisted, summary
# ******************************************************************************
