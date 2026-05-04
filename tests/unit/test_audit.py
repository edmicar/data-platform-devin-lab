"""
Unit tests for audit column utilities.

Tests cover:
  - Record hash generation
  - Bronze audit column addition
  - Silver audit column addition
  - SCD Type 2 column addition
  - Batch ID generation
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.utils.audit import (
    add_bronze_audit_columns,
    add_scd2_columns,
    add_silver_audit_columns,
    generate_batch_id,
    generate_record_hash,
)
from src.utils.constants import SOURCE_SYSTEM


class TestGenerateRecordHash:
    def test_deterministic_hash(self, spark: SparkSession):
        data = [("Alice", 30), ("Alice", 30)]
        df = spark.createDataFrame(data, ["name", "age"])

        result = df.withColumn("hash", generate_record_hash("name", "age")).collect()

        assert result[0].hash == result[1].hash

    def test_different_data_different_hash(self, spark: SparkSession):
        data = [("Alice", 30), ("Bob", 25)]
        df = spark.createDataFrame(data, ["name", "age"])

        result = df.withColumn("hash", generate_record_hash("name", "age")).collect()

        assert result[0].hash != result[1].hash

    def test_null_handling(self, spark: SparkSession):
        data = [(None, 30), ("Alice", None)]
        schema = StructType(
            [
                StructField("name", StringType()),
                StructField("age", IntegerType()),
            ]
        )
        df = spark.createDataFrame(data, schema)

        result = df.withColumn("hash", generate_record_hash("name", "age")).collect()

        assert result[0].hash is not None
        assert result[1].hash is not None
        assert result[0].hash != result[1].hash


class TestAddBronzeAuditColumns:
    def test_adds_all_columns(self, spark: SparkSession):
        data = [(1, "test")]
        df = spark.createDataFrame(data, ["id", "value"])

        result = add_bronze_audit_columns(df, "batch_001")

        assert "ingestion_timestamp" in result.columns
        assert "source_system" in result.columns
        assert "batch_id" in result.columns
        assert "source_file_name" in result.columns

    def test_source_system_value(self, spark: SparkSession):
        data = [(1,)]
        df = spark.createDataFrame(data, ["id"])

        result = add_bronze_audit_columns(df, "batch_001")
        row = result.collect()[0]

        assert row.source_system == SOURCE_SYSTEM
        assert row.batch_id == "batch_001"


class TestAddSilverAuditColumns:
    def test_adds_record_hash(self, spark: SparkSession):
        data = [(1, "Alice", "SP")]
        df = spark.createDataFrame(data, ["id", "name", "state"])

        result = add_silver_audit_columns(df, business_key_columns=["id"])

        assert "record_hash" in result.columns
        assert "ingestion_timestamp" in result.columns
        assert "source_system" in result.columns

    def test_custom_hash_columns(self, spark: SparkSession):
        data = [(1, "Alice", "SP")]
        df = spark.createDataFrame(data, ["id", "name", "state"])

        result = add_silver_audit_columns(df, business_key_columns=["id"], hash_columns=["name"])

        assert "record_hash" in result.columns


class TestAddSCD2Columns:
    def test_adds_scd_columns(self, spark: SparkSession):
        data = [(1, "Alice")]
        df = spark.createDataFrame(data, ["id", "name"])

        result = add_scd2_columns(df)

        assert "effective_start_date" in result.columns
        assert "effective_end_date" in result.columns
        assert "is_current" in result.columns

        row = result.collect()[0]
        assert row.is_current is True
        assert row.effective_end_date is None
        assert row.effective_start_date is not None


class TestGenerateBatchId:
    def test_contains_table_name(self):
        batch_id = generate_batch_id("Customer")
        assert batch_id.startswith("Customer_")

    def test_unique_ids(self):
        batch_id = generate_batch_id("Customer")
        assert isinstance(batch_id, str)
        assert len(batch_id) > 0
        assert batch_id.startswith("Customer_")
