"""
Audit column utilities for the Credit & Risk Lakehouse migration.

Adds standard audit columns for lineage, traceability, and SCD Type 2 tracking.
"""

import hashlib
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.utils.constants import SOURCE_SYSTEM


def generate_record_hash(*cols: str) -> F.Column:
    """Generate MD5 hash from concatenation of specified columns for change detection."""
    concat_cols = F.concat_ws("||", *[F.coalesce(F.col(c).cast(StringType()), F.lit("__NULL__")) for c in cols])
    return F.md5(concat_cols)


def add_bronze_audit_columns(df: DataFrame, batch_id: str) -> DataFrame:
    """Add audit columns for Bronze layer ingestion."""
    return (
        df.withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


def add_silver_audit_columns(
    df: DataFrame,
    business_key_columns: list[str],
    hash_columns: list[str] | None = None,
) -> DataFrame:
    """
    Add audit columns for Silver layer.

    For SCD Type 2 tables, adds effective_start_date, effective_end_date, and is_current.
    For all tables, adds record_hash for change detection.
    """
    if hash_columns is None:
        hash_columns = [c for c in df.columns if c not in business_key_columns]

    return (
        df.withColumn("record_hash", generate_record_hash(*hash_columns))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
    )


def add_scd2_columns(df: DataFrame) -> DataFrame:
    """Add SCD Type 2 tracking columns."""
    return (
        df.withColumn("effective_start_date", F.current_timestamp())
        .withColumn("effective_end_date", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )


def generate_batch_id(source_table: str) -> str:
    """Generate a unique batch ID for tracking ingestion lineage."""
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    raw = f"{SOURCE_SYSTEM}_{source_table}_{timestamp}"
    short_hash = hashlib.md5(raw.encode()).hexdigest()[:8]
    return f"{source_table}_{timestamp}_{short_hash}"
