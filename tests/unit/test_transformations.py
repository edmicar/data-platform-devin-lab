"""
Unit tests for transformation utilities.

Tests cover:
  - String standardization
  - CPF standardization
  - Deduplication logic
  - Credit risk classification
  - SCD Type 2 merge logic
"""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.utils.transformations import (
    apply_scd_type2,
    classify_credit_risk,
    deduplicate,
    standardize_cpf,
    standardize_strings,
)


class TestStandardizeStrings:
    def test_uppercase_and_trim(self, spark: SparkSession):
        data = [("  john doe  ",), ("  Jane Smith",), ("BOB",)]
        df = spark.createDataFrame(data, ["name"])

        result = standardize_strings(df, ["name"])
        names = [row.name for row in result.collect()]

        assert names == ["JOHN DOE", "JANE SMITH", "BOB"]

    def test_nonexistent_column_ignored(self, spark: SparkSession):
        data = [("test",)]
        df = spark.createDataFrame(data, ["name"])

        result = standardize_strings(df, ["nonexistent"])
        assert result.count() == 1

    def test_null_values_preserved(self, spark: SparkSession):
        data = [(None,), ("test",)]
        df = spark.createDataFrame(data, ["name"])

        result = standardize_strings(df, ["name"])
        values = [row.name for row in result.collect()]

        assert values[0] is None
        assert values[1] == "TEST"


class TestStandardizeCpf:
    def test_removes_formatting(self, spark: SparkSession):
        data = [("123.456.789-00",), ("98765432100",)]
        df = spark.createDataFrame(data, ["cpf"])

        result = standardize_cpf(df)
        cpfs = [row.cpf for row in result.collect()]

        assert cpfs == ["12345678900", "98765432100"]

    def test_pads_short_cpf(self, spark: SparkSession):
        data = [("1234567890",)]
        df = spark.createDataFrame(data, ["cpf"])

        result = standardize_cpf(df)
        cpfs = [row.cpf for row in result.collect()]

        assert cpfs == ["01234567890"]
        assert len(cpfs[0]) == 11


class TestDeduplicate:
    def test_keeps_latest_record(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField("name", StringType()),
                StructField("updated_at", TimestampType()),
            ]
        )
        data = [
            (1, "Old Name", datetime(2024, 1, 1)),
            (1, "New Name", datetime(2024, 6, 1)),
            (2, "Only Version", datetime(2024, 3, 1)),
        ]
        df = spark.createDataFrame(data, schema)

        result = deduplicate(df, ["id"], "updated_at")
        rows = {row.id: row.name for row in result.collect()}

        assert rows[1] == "New Name"
        assert rows[2] == "Only Version"
        assert result.count() == 2

    def test_keeps_earliest_when_ascending(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField("value", StringType()),
                StructField("updated_at", TimestampType()),
            ]
        )
        data = [
            (1, "First", datetime(2024, 1, 1)),
            (1, "Second", datetime(2024, 6, 1)),
        ]
        df = spark.createDataFrame(data, schema)

        result = deduplicate(df, ["id"], "updated_at", ascending=True)
        value = result.collect()[0].value

        assert value == "First"


class TestCreditRiskClassification:
    @pytest.mark.parametrize(
        "score,expected",
        [
            (850, "LOW"),
            (800, "LOW"),
            (750, "MEDIUM"),
            (600, "MEDIUM"),
            (500, "HIGH"),
            (400, "HIGH"),
            (300, "VERY_HIGH"),
            (200, "VERY_HIGH"),
            (100, "CRITICAL"),
            (0, "CRITICAL"),
        ],
    )
    def test_classification_boundaries(self, spark: SparkSession, score: int, expected: str):
        df = spark.createDataFrame([(score,)], ["latest_credit_score"])
        result = df.withColumn("risk", classify_credit_risk()).collect()[0].risk
        assert result == expected


class TestSCDType2:
    def _make_df(self, spark: SparkSession, data, schema):
        return spark.createDataFrame(data, schema)

    def test_new_records_inserted(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("name", StringType()),
                StructField("record_hash", StringType()),
                StructField("effective_start_date", TimestampType()),
                StructField("effective_end_date", TimestampType()),
                StructField("is_current", StringType()),
            ]
        )

        current_data = [
            (1, "Alice", "hash_a", datetime(2024, 1, 1), None, "true"),
        ]
        incoming_data = [
            (2, "Bob", "hash_b", datetime(2024, 6, 1), None, "true"),
        ]

        current_df = self._make_df(spark, current_data, schema)
        incoming_df = self._make_df(spark, incoming_data, schema)

        result = apply_scd_type2(current_df, incoming_df, ["customer_id"])

        assert result.count() == 2
        ids = sorted([row.customer_id for row in result.collect()])
        assert ids == [1, 2]

    def test_changed_records_versioned(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("name", StringType()),
                StructField("record_hash", StringType()),
                StructField("effective_start_date", TimestampType()),
                StructField("effective_end_date", TimestampType()),
                StructField("is_current", StringType()),
            ]
        )

        current_data = [
            (1, "Alice Old", "hash_old", datetime(2024, 1, 1), None, "true"),
        ]
        incoming_data = [
            (1, "Alice New", "hash_new", datetime(2024, 6, 1), None, "true"),
        ]

        current_df = self._make_df(spark, current_data, schema)
        incoming_df = self._make_df(spark, incoming_data, schema)

        result = apply_scd_type2(current_df, incoming_df, ["customer_id"])

        assert result.count() == 2

        closed = result.filter(F.col("is_current") == "false").collect()
        assert len(closed) == 1
        assert closed[0].name == "Alice Old"

        current = result.filter(F.col("is_current") == "true").collect()
        assert len(current) == 1
        assert current[0].name == "Alice New"

    def test_unchanged_records_kept(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("name", StringType()),
                StructField("record_hash", StringType()),
                StructField("effective_start_date", TimestampType()),
                StructField("effective_end_date", TimestampType()),
                StructField("is_current", StringType()),
            ]
        )

        current_data = [
            (1, "Alice", "same_hash", datetime(2024, 1, 1), None, "true"),
        ]
        incoming_data = [
            (1, "Alice", "same_hash", datetime(2024, 6, 1), None, "true"),
        ]

        current_df = self._make_df(spark, current_data, schema)
        incoming_df = self._make_df(spark, incoming_data, schema)

        result = apply_scd_type2(current_df, incoming_df, ["customer_id"])

        assert result.count() == 1
        assert result.collect()[0].name == "Alice"
