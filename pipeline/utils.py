"""
Utility functions for the Nedbank DE Challenge Pipeline.
"""

import os
import yaml
import logging
from typing import Dict, Any, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, current_timestamp, to_date, to_timestamp,
    year, month, dayofmonth, concat_ws, when, floor,
    datediff, current_date, sha2, conv, expr
)
from pyspark.sql.types import StructType


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load pipeline configuration from YAML file."""
    if config_path is None:
        config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)


def create_spark_session(config: Dict[str, Any]) -> SparkSession:
    """Create SparkSession tuned for 2GB RAM / 2 vCPU scoring environment."""
    spark_config = config.get('spark', {})
    builder = SparkSession.builder \
        .master(spark_config.get('master', 'local[2]')) \
        .appName(spark_config.get('app_name', 'nedbank-de-pipeline')) \
        .config("spark.executor.memory", spark_config.get('executor_memory', '1g')) \
        .config("spark.driver.memory", spark_config.get('driver_memory', '512m')) \
        .config("spark.default.parallelism", str(spark_config.get('default_parallelism', 2))) \
        .config("spark.sql.shuffle.partitions", str(spark_config.get('shuffle_partitions', 4))) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0") \
        .config("spark.jars.ivy", "/root/.ivy2") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")

    return builder.getOrCreate()


def setup_logging(level: str = "INFO") -> logging.Logger:
    """Setup logging configuration."""
    logger = logging.getLogger('nedbank_pipeline')
    logger.setLevel(getattr(logging, level.upper()))
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Add ingestion timestamp and date columns."""
    return df \
        .withColumn("_ingestion_timestamp", current_timestamp()) \
        .withColumn("_ingestion_date", to_date(col("_ingestion_timestamp")))


def generate_surrogate_key(df: DataFrame, natural_key_col: str, sk_col: str) -> DataFrame:
    """
    Generate a stable, non-null surrogate key from a natural key.
    Uses SHA-256 hex -> base-10 conversion -> BIGINT.
    sha2() returns a hex string; conv() converts hex->decimal before casting.
    Direct cast of hex string to BIGINT returns null, so conv() is required.
    """
    return df.withColumn(
        sk_col,
        conv(sha2(col(natural_key_col).cast("string"), 256), 16, 10).cast("decimal(38,0)").cast("bigint")
    )


def standardize_date(df: DataFrame, col_name: str) -> DataFrame:
    """
    Standardize a date column to DATE type.
    Handles: YYYY-MM-DD, DD/MM/YYYY, and Unix epoch integers (Stage 2).
    Returns null for null inputs; falls back to Spark's default parser for other formats.
    """
    return df.withColumn(
        col_name,
        when(col(col_name).isNull(), lit(None).cast("date"))
        # ISO format: YYYY-MM-DD
        .when(col(col_name).cast("string").rlike(r"^\d{4}-\d{2}-\d{2}$"),
              to_date(col(col_name).cast("string"), "yyyy-MM-dd"))
        # European format: DD/MM/YYYY
        .when(col(col_name).cast("string").rlike(r"^\d{2}/\d{2}/\d{4}$"),
              to_date(col(col_name).cast("string"), "dd/MM/yyyy"))
        # Unix epoch integer (Stage 2)
        .when(col(col_name).cast("string").rlike(r"^\d{9,11}$"),
              to_date(to_timestamp(col(col_name).cast("long"))))
        # Fallback
        .otherwise(to_date(col(col_name).cast("string")))
    )


def combine_date_time(df: DataFrame, date_col: str, time_col: str, output_col: str) -> DataFrame:
    """Combine a DATE column and HH:MM:SS string into a TIMESTAMP column."""
    return df.withColumn(
        output_col,
        to_timestamp(
            concat_ws(" ", col(date_col).cast("string"), col(time_col)),
            "yyyy-MM-dd HH:mm:ss"
        )
    )


def derive_age_band(df: DataFrame, dob_col: str, age_band_col: str, age_bands: list) -> DataFrame:
    """
    Derive age_band string from a date-of-birth column.
    age_bands list must contain dicts with 'min' and 'label' keys,
    sorted descending by min (highest age first).
    """
    df = df.withColumn(
        "_age",
        floor(datediff(current_date(), col(dob_col)) / 365.25).cast("int")
    )
    age_expr = when(col("_age").isNull(), lit(None).cast("string"))
    for band in sorted(age_bands, key=lambda x: x['min'], reverse=True):
        age_expr = age_expr.when(col("_age") >= band['min'], lit(band['label']))
    age_expr = age_expr.otherwise(lit(None).cast("string"))
    return df.withColumn(age_band_col, age_expr).drop("_age")


def add_date_partitions(df: DataFrame, date_col: str) -> DataFrame:
    """Add year/month/day partition helper columns from a date column."""
    return df \
        .withColumn("transaction_date_year", year(col(date_col))) \
        .withColumn("transaction_date_month", month(col(date_col))) \
        .withColumn("transaction_date_day", dayofmonth(col(date_col)))


def flatten_nested_json(df: DataFrame) -> DataFrame:
    """
    Flatten one level of nested structs (location, metadata) in transactions.
    Struct fields are extracted as {struct_name}_{field_name} columns.
    Non-struct columns are passed through unchanged.
    """
    flat_cols = []
    for field in df.schema.fields:
        if isinstance(field.dataType, StructType):
            for subfield in field.dataType.fields:
                flat_cols.append(
                    col(f"`{field.name}`.`{subfield.name}`").alias(f"{field.name}_{subfield.name}")
                )
        else:
            flat_cols.append(col(f"`{field.name}`"))
    return df.select(flat_cols)


def standardize_currency(df: DataFrame, col_name: str, target_currency: str = "ZAR") -> DataFrame:
    """
    Standardise currency variants to target_currency.
    Known variants: R, rands, 710 (ISO numeric), zar (lowercase).
    Records with non-standard source values are flagged via dq_flag in transform.py.
    The currency column itself is always normalised to ZAR in the output.
    """
    return df.withColumn(col_name, lit(target_currency))


def validate_required_columns(
    df: DataFrame, required_cols: list, table_name: str, logger: logging.Logger
) -> bool:
    """Log a warning for any missing required columns. Returns False if any are missing."""
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        logger.warning(f"Missing columns in {table_name}: {missing}")
        return False
    return True


def get_delta_table_path(base_path: str, table_name: str) -> str:
    """Construct full Delta table path."""
    return f"{base_path}/{table_name}"


def write_delta_table(
    df: DataFrame,
    path: str,
    mode: str = "overwrite",
    partition_cols: list = None,
    merge_schema: bool = False
) -> None:
    """Write DataFrame as a Delta table."""
    writer = df.write.format("delta").mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    writer.save(path)


def read_delta_table(spark: SparkSession, path: str) -> DataFrame:
    """Read a Delta table from path."""
    return spark.read.format("delta").load(path)


def table_exists(spark: SparkSession, path: str) -> bool:
    """Check if a Delta table exists at path."""
    from delta import DeltaTable
    return DeltaTable.isDeltaTable(spark, path)
