"""
Unit tests for data quality rules.

Validates that DLT Expectation expressions are syntactically correct
and produce expected results when evaluated against test data.
"""

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.utils.data_quality import (
    CREDIT_SCORE_EXPECTATIONS,
    CUSTOMER_EXPECTATIONS,
    LOAN_CONTRACT_EXPECTATIONS,
    PAYMENT_TRANSACTION_EXPECTATIONS,
)


class TestCustomerExpectations:
    def test_valid_customer_passes(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("cpf", StringType()),
                StructField("full_name", StringType()),
                StructField("customer_status", StringType()),
            ]
        )
        data = [(1, "12345678901", "João Silva", "ACTIVE")]
        df = spark.createDataFrame(data, schema)

        for rule_name, expr in CUSTOMER_EXPECTATIONS.items():
            result = df.filter(expr).count()
            assert result == 1, f"Rule {rule_name} failed for valid data"

    def test_null_customer_id_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("cpf", StringType()),
                StructField("full_name", StringType()),
                StructField("customer_status", StringType()),
            ]
        )
        data = [(None, "12345678901", "João Silva", "ACTIVE")]
        df = spark.createDataFrame(data, schema)

        result = df.filter(CUSTOMER_EXPECTATIONS["valid_customer_id"]).count()
        assert result == 0

    def test_invalid_status_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("customer_id", IntegerType()),
                StructField("cpf", StringType()),
                StructField("full_name", StringType()),
                StructField("customer_status", StringType()),
            ]
        )
        data = [(1, "12345678901", "João Silva", "UNKNOWN")]
        df = spark.createDataFrame(data, schema)

        result = df.filter(CUSTOMER_EXPECTATIONS["valid_customer_status"]).count()
        assert result == 0


class TestCreditScoreExpectations:
    def test_valid_score_passes(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("score_id", IntegerType()),
                StructField("customer_id", IntegerType()),
                StructField("score_date", StringType()),
                StructField("score_value", IntegerType()),
            ]
        )
        data = [(1, 100, "2024-01-01", 750)]
        df = spark.createDataFrame(data, schema)

        for rule_name, expr in CREDIT_SCORE_EXPECTATIONS.items():
            result = df.filter(expr).count()
            assert result == 1, f"Rule {rule_name} failed for valid data"

    def test_score_out_of_range_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("score_id", IntegerType()),
                StructField("customer_id", IntegerType()),
                StructField("score_date", StringType()),
                StructField("score_value", IntegerType()),
            ]
        )
        data = [(1, 100, "2024-01-01", 1500)]
        df = spark.createDataFrame(data, schema)

        result = df.filter(CREDIT_SCORE_EXPECTATIONS["valid_score_range"]).count()
        assert result == 0

    def test_negative_score_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("score_id", IntegerType()),
                StructField("customer_id", IntegerType()),
                StructField("score_date", StringType()),
                StructField("score_value", IntegerType()),
            ]
        )
        data = [(1, 100, "2024-01-01", -10)]
        df = spark.createDataFrame(data, schema)

        result = df.filter(CREDIT_SCORE_EXPECTATIONS["valid_score_range"]).count()
        assert result == 0


class TestPaymentTransactionExpectations:
    def test_valid_payment_passes(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("transaction_id", IntegerType()),
                StructField("schedule_id", IntegerType()),
                StructField("contract_id", IntegerType()),
                StructField("amount_paid", DecimalType(18, 2)),
                StructField("transaction_status", StringType()),
                StructField("penalty_amount", DecimalType(18, 2)),
            ]
        )
        data = [(1, 1, 1, Decimal("500.00"), "COMPLETED", Decimal("0.00"))]
        df = spark.createDataFrame(data, schema)

        for rule_name, expr in PAYMENT_TRANSACTION_EXPECTATIONS.items():
            result = df.filter(expr).count()
            assert result == 1, f"Rule {rule_name} failed for valid data"

    def test_negative_payment_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("transaction_id", IntegerType()),
                StructField("schedule_id", IntegerType()),
                StructField("contract_id", IntegerType()),
                StructField("amount_paid", DecimalType(18, 2)),
                StructField("transaction_status", StringType()),
                StructField("penalty_amount", DecimalType(18, 2)),
            ]
        )
        data = [(1, 1, 1, Decimal("-100.00"), "COMPLETED", Decimal("0.00"))]
        df = spark.createDataFrame(data, schema)

        result = df.filter(PAYMENT_TRANSACTION_EXPECTATIONS["valid_amount_paid"]).count()
        assert result == 0


class TestLoanContractExpectations:
    def test_valid_contract_passes(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("contract_id", IntegerType()),
                StructField("account_id", IntegerType()),
                StructField("product_id", IntegerType()),
                StructField("principal_amount", DecimalType(18, 2)),
                StructField("contract_status", StringType()),
                StructField("interest_rate", DecimalType(8, 4)),
                StructField("outstanding_balance", DecimalType(18, 2)),
            ]
        )
        data = [(1, 1, 1, Decimal("10000.00"), "ACTIVE", Decimal("0.0200"), Decimal("5000.00"))]
        df = spark.createDataFrame(data, schema)

        for rule_name, expr in LOAN_CONTRACT_EXPECTATIONS.items():
            result = df.filter(expr).count()
            assert result == 1, f"Rule {rule_name} failed for valid data"

    def test_null_contract_id_fails(self, spark: SparkSession):
        schema = StructType(
            [
                StructField("contract_id", IntegerType()),
                StructField("account_id", IntegerType()),
                StructField("product_id", IntegerType()),
                StructField("principal_amount", DecimalType(18, 2)),
                StructField("contract_status", StringType()),
                StructField("interest_rate", DecimalType(8, 4)),
                StructField("outstanding_balance", DecimalType(18, 2)),
            ]
        )
        data = [(None, 1, 1, Decimal("10000.00"), "ACTIVE", Decimal("0.0200"), Decimal("5000.00"))]
        df = spark.createDataFrame(data, schema)

        result = df.filter(LOAN_CONTRACT_EXPECTATIONS["valid_contract_id"]).count()
        assert result == 0
