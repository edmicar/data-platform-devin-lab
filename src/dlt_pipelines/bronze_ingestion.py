"""
Bronze Layer - DLT Pipeline for Credit & Risk Data Ingestion.

Ingests raw data from the SQL Server extraction landing zone (Parquet files)
using Auto Loader pattern. Data is loaded as-is with audit columns added.

Unity Catalog target: lakehouse_finance_dev.bronze_credit

Each table uses:
  - cloudFiles (Auto Loader) for incremental file ingestion
  - DLT Expectations for basic structural validation
  - Audit columns: ingestion_timestamp, source_system, batch_id, source_file_name
"""

# NOTE: This module is designed to run inside a Databricks DLT pipeline.
# `dlt` is available at runtime in the DLT execution environment.
# For local testing and linting, we use a try/except import pattern.

try:
    import dlt
except ImportError:
    pass

from pyspark.sql import functions as F

from src.utils.audit import generate_batch_id
from src.utils.constants import CHECKPOINT_BASE, LANDING_ZONE_BASE, SOURCE_SYSTEM


# ============================================================================
# Bronze: Customer
# ============================================================================
@dlt.table(
    name="raw_customer",
    comment="Raw customer data ingested from SQL Server DW. Source: dbo.Customer",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect("valid_cpf_not_null", "cpf IS NOT NULL")
def bronze_raw_customer():
    batch_id = generate_batch_id("Customer")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/customer/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/customer")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: Account
# ============================================================================
@dlt.table(
    name="raw_account",
    comment="Raw account data ingested from SQL Server DW. Source: dbo.Account",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_account_id", "account_id IS NOT NULL")
@dlt.expect("valid_account_customer_id", "customer_id IS NOT NULL")
def bronze_raw_account():
    batch_id = generate_batch_id("Account")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/account/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/account")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: LoanContract
# ============================================================================
@dlt.table(
    name="raw_loan_contract",
    comment="Raw loan contract data from SQL Server DW. Source: dbo.LoanContract",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_contract_id", "contract_id IS NOT NULL")
@dlt.expect("valid_contract_account_id", "account_id IS NOT NULL")
def bronze_raw_loan_contract():
    batch_id = generate_batch_id("LoanContract")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/loan_contract/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/loan_contract")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: PaymentSchedule
# ============================================================================
@dlt.table(
    name="raw_payment_schedule",
    comment="Raw payment schedule data from SQL Server DW. Source: dbo.PaymentSchedule",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_schedule_id", "schedule_id IS NOT NULL")
@dlt.expect("valid_schedule_contract_id", "contract_id IS NOT NULL")
def bronze_raw_payment_schedule():
    batch_id = generate_batch_id("PaymentSchedule")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/payment_schedule/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/payment_schedule")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: PaymentTransaction
# ============================================================================
@dlt.table(
    name="raw_payment_transaction",
    comment="Raw payment transaction data from SQL Server DW. Source: dbo.PaymentTransaction",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_transaction_id", "transaction_id IS NOT NULL")
@dlt.expect("valid_amount_paid", "amount_paid >= 0")
def bronze_raw_payment_transaction():
    batch_id = generate_batch_id("PaymentTransaction")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/payment_transaction/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/payment_transaction")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: CreditScoreHistory
# ============================================================================
@dlt.table(
    name="raw_credit_score_history",
    comment="Raw credit score history from SQL Server DW. Source: dbo.CreditScoreHistory",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_score_id", "score_id IS NOT NULL")
@dlt.expect("valid_score_customer_id", "customer_id IS NOT NULL")
@dlt.expect("valid_score_range", "score_value >= 0 AND score_value <= 1000")
def bronze_raw_credit_score_history():
    batch_id = generate_batch_id("CreditScoreHistory")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/credit_score_history/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/credit_score_history")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: Branch
# ============================================================================
@dlt.table(
    name="raw_branch",
    comment="Raw branch data from SQL Server DW. Source: dbo.Branch",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_branch_id", "branch_id IS NOT NULL")
@dlt.expect("valid_branch_code", "branch_code IS NOT NULL")
def bronze_raw_branch():
    batch_id = generate_batch_id("Branch")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/branch/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/branch")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )


# ============================================================================
# Bronze: Product
# ============================================================================
@dlt.table(
    name="raw_product",
    comment="Raw product catalog data from SQL Server DW. Source: dbo.Product",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("valid_product_code", "product_code IS NOT NULL")
def bronze_raw_product():
    batch_id = generate_batch_id("Product")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze/product/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_ZONE_BASE}/product")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file_name", F.input_file_name())
    )
