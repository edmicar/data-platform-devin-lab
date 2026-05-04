"""
Common transformation utilities for Silver and Gold layers.

Includes standardization, deduplication, and SCD Type 2 merge logic.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def standardize_strings(df: DataFrame, columns: list[str]) -> DataFrame:
    """Trim and uppercase string columns for consistency."""
    for col_name in columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.upper(F.trim(F.col(col_name))))
    return df


def standardize_cpf(df: DataFrame, cpf_column: str = "cpf") -> DataFrame:
    """Remove formatting characters from CPF and ensure 11-digit zero-padded string."""
    return df.withColumn(
        cpf_column,
        F.lpad(
            F.regexp_replace(F.col(cpf_column), r"[.\-/]", ""),
            11,
            "0",
        ),
    )


def deduplicate(
    df: DataFrame,
    key_columns: list[str],
    order_column: str = "updated_at",
    ascending: bool = False,
) -> DataFrame:
    """
    Deduplicate records keeping the most recent version based on order_column.
    Default keeps the latest record (descending order).
    """
    window = Window.partitionBy(*key_columns).orderBy(
        F.col(order_column).desc() if not ascending else F.col(order_column).asc()
    )
    return df.withColumn("_row_num", F.row_number().over(window)).filter(F.col("_row_num") == 1).drop("_row_num")


def apply_scd_type2(
    current_df: DataFrame,
    incoming_df: DataFrame,
    business_key: list[str],
    hash_column: str = "record_hash",
) -> DataFrame:
    """
    Apply SCD Type 2 logic.

    - New records: insert with is_current=True
    - Changed records: close current version (set effective_end_date, is_current=False)
                       and insert new version with is_current=True
    - Unchanged records: keep as-is

    Both DataFrames must have: record_hash, effective_start_date, effective_end_date, is_current
    """
    # Records in current that have no match in incoming -> unchanged, keep
    unchanged = current_df.join(incoming_df, on=business_key, how="left_anti")

    # Records in current that match incoming but hash is same -> unchanged
    matched = current_df.alias("curr").join(
        incoming_df.alias("inc"),
        on=[F.col(f"curr.{k}") == F.col(f"inc.{k}") for k in business_key],
        how="inner",
    )

    unchanged_matched = matched.filter(F.col(f"curr.{hash_column}") == F.col(f"inc.{hash_column}")).select(
        [F.col(f"curr.{c}") for c in current_df.columns]
    )

    # Records in current that match incoming but hash is different -> close
    changed_current = (
        matched.filter(F.col(f"curr.{hash_column}") != F.col(f"inc.{hash_column}"))
        .select([F.col(f"curr.{c}") for c in current_df.columns])
        .withColumn("effective_end_date", F.current_timestamp())
        .withColumn("is_current", F.lit(False))
    )

    # Changed records from incoming -> new current versions
    changed_incoming = (
        matched.filter(F.col(f"curr.{hash_column}") != F.col(f"inc.{hash_column}"))
        .select([F.col(f"inc.{c}") for c in incoming_df.columns])
        .withColumn("effective_start_date", F.current_timestamp())
        .withColumn("effective_end_date", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )

    # Brand new records (in incoming but not in current)
    new_records = incoming_df.join(current_df, on=business_key, how="left_anti")

    return (
        unchanged.unionByName(unchanged_matched)
        .unionByName(changed_current)
        .unionByName(changed_incoming)
        .unionByName(new_records)
    )


def classify_credit_risk(score_column: str = "latest_credit_score") -> F.Column:
    """Classify credit risk based on score thresholds used by Brazilian financial institutions."""
    return (
        F.when(F.col(score_column) >= 800, F.lit("LOW"))
        .when(F.col(score_column) >= 600, F.lit("MEDIUM"))
        .when(F.col(score_column) >= 400, F.lit("HIGH"))
        .when(F.col(score_column) >= 200, F.lit("VERY_HIGH"))
        .otherwise(F.lit("CRITICAL"))
    )
