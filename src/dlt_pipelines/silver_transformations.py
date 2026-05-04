"""
Silver Layer - DLT Pipeline for Credit & Risk Data Cleansing and Standardization.

Reads from Bronze tables and applies:
  - Data cleansing and standardization
  - Deduplication based on business keys
  - Data quality expectations (DLT Expectations)
  - SCD Type 2 for Customer and CreditScoreHistory
  - Audit columns: record_hash, ingestion_timestamp, source_system
  - SCD columns: effective_start_date, effective_end_date, is_current

Unity Catalog target: lakehouse_finance_dev.silver_credit
"""

try:
    import dlt
except ImportError:
    pass


from src.utils.audit import add_scd2_columns, add_silver_audit_columns
from src.utils.data_quality import (
    ACCOUNT_EXPECTATIONS,
    BRANCH_EXPECTATIONS,
    CREDIT_SCORE_EXPECTATIONS,
    CUSTOMER_EXPECTATIONS,
    LOAN_CONTRACT_EXPECTATIONS,
    PAYMENT_SCHEDULE_EXPECTATIONS,
    PAYMENT_TRANSACTION_EXPECTATIONS,
    PRODUCT_EXPECTATIONS,
)
from src.utils.transformations import deduplicate, standardize_cpf, standardize_strings


# ============================================================================
# Silver: Customer (SCD Type 2)
# ============================================================================
@dlt.table(
    name="customer",
    comment="Cleansed customer data with SCD Type 2 tracking. Business key: customer_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
    },
)
@dlt.expect_all(CUSTOMER_EXPECTATIONS)
def silver_customer():
    bronze_df = dlt.read("raw_customer")

    cleaned = (
        bronze_df.transform(
            lambda df: standardize_strings(
                df,
                [
                    "full_name",
                    "gender",
                    "marital_status",
                    "employment_status",
                    "customer_status",
                    "address_city",
                    "address_state",
                ],
            )
        )
        .transform(lambda df: standardize_cpf(df))
        .transform(lambda df: deduplicate(df, ["customer_id"]))
    )

    with_audit = add_silver_audit_columns(
        cleaned,
        business_key_columns=["customer_id"],
        hash_columns=[
            "cpf",
            "full_name",
            "email",
            "phone_number",
            "address_street",
            "address_city",
            "address_state",
            "address_zip_code",
            "income_bracket",
            "employment_status",
            "customer_status",
        ],
    )

    return add_scd2_columns(with_audit)


# ============================================================================
# Silver: Account
# ============================================================================
@dlt.table(
    name="account",
    comment="Cleansed account data. Business key: account_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(ACCOUNT_EXPECTATIONS)
def silver_account():
    bronze_df = dlt.read("raw_account")

    cleaned = bronze_df.transform(
        lambda df: standardize_strings(df, ["account_type", "account_status", "currency_code"])
    ).transform(lambda df: deduplicate(df, ["account_id"]))

    return add_silver_audit_columns(cleaned, business_key_columns=["account_id"])


# ============================================================================
# Silver: LoanContract
# ============================================================================
@dlt.table(
    name="loan_contract",
    comment="Cleansed loan contract data. Business key: contract_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(LOAN_CONTRACT_EXPECTATIONS)
def silver_loan_contract():
    bronze_df = dlt.read("raw_loan_contract")

    cleaned = bronze_df.transform(lambda df: standardize_strings(df, ["contract_status", "collateral_type"])).transform(
        lambda df: deduplicate(df, ["contract_id"])
    )

    return add_silver_audit_columns(cleaned, business_key_columns=["contract_id"])


# ============================================================================
# Silver: PaymentSchedule
# ============================================================================
@dlt.table(
    name="payment_schedule",
    comment="Cleansed payment schedule data. Business key: schedule_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(PAYMENT_SCHEDULE_EXPECTATIONS)
def silver_payment_schedule():
    bronze_df = dlt.read("raw_payment_schedule")

    cleaned = bronze_df.transform(lambda df: standardize_strings(df, ["schedule_status"])).transform(
        lambda df: deduplicate(df, ["schedule_id"])
    )

    return add_silver_audit_columns(cleaned, business_key_columns=["schedule_id"])


# ============================================================================
# Silver: PaymentTransaction
# ============================================================================
@dlt.table(
    name="payment_transaction",
    comment="Cleansed payment transaction data. Business key: transaction_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(PAYMENT_TRANSACTION_EXPECTATIONS)
def silver_payment_transaction():
    bronze_df = dlt.read("raw_payment_transaction")

    cleaned = bronze_df.transform(
        lambda df: standardize_strings(df, ["payment_method", "transaction_status"])
    ).transform(lambda df: deduplicate(df, ["transaction_id"]))

    return add_silver_audit_columns(cleaned, business_key_columns=["transaction_id"])


# ============================================================================
# Silver: CreditScoreHistory (SCD Type 2)
# ============================================================================
@dlt.table(
    name="credit_score_history",
    comment="Cleansed credit score history with SCD Type 2. Business key: score_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
    },
)
@dlt.expect_all(CREDIT_SCORE_EXPECTATIONS)
def silver_credit_score_history():
    bronze_df = dlt.read("raw_credit_score_history")

    cleaned = bronze_df.transform(
        lambda df: standardize_strings(df, ["score_provider", "score_model", "risk_category", "assessment_reason"])
    ).transform(lambda df: deduplicate(df, ["score_id"]))

    with_audit = add_silver_audit_columns(
        cleaned,
        business_key_columns=["score_id"],
        hash_columns=["customer_id", "score_date", "score_value", "score_provider", "score_model", "risk_category"],
    )

    return add_scd2_columns(with_audit)


# ============================================================================
# Silver: Branch
# ============================================================================
@dlt.table(
    name="branch",
    comment="Cleansed branch data. Business key: branch_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(BRANCH_EXPECTATIONS)
def silver_branch():
    bronze_df = dlt.read("raw_branch")

    cleaned = bronze_df.transform(
        lambda df: standardize_strings(df, ["branch_name", "region", "city", "state", "branch_status"])
    ).transform(lambda df: deduplicate(df, ["branch_id"]))

    return add_silver_audit_columns(cleaned, business_key_columns=["branch_id"])


# ============================================================================
# Silver: Product
# ============================================================================
@dlt.table(
    name="product",
    comment="Cleansed product catalog data. Business key: product_id",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(PRODUCT_EXPECTATIONS)
def silver_product():
    bronze_df = dlt.read("raw_product")

    cleaned = bronze_df.transform(
        lambda df: standardize_strings(df, ["product_code", "product_name", "product_category", "product_status"])
    ).transform(lambda df: deduplicate(df, ["product_id"]))

    return add_silver_audit_columns(cleaned, business_key_columns=["product_id"])
