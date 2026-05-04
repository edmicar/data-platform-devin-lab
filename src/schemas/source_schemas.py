"""
SQL Server source table schemas for the Credit & Risk domain.

These schemas represent the on-premises SQL Server Data Warehouse tables
that will be migrated to the Databricks Lakehouse.

Source system: SQLSERVER_DW_CREDIT
Database: CreditRiskDW
"""

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("cpf", StringType(), nullable=False),
        StructField("full_name", StringType(), nullable=False),
        StructField("date_of_birth", DateType(), nullable=True),
        StructField("gender", StringType(), nullable=True),
        StructField("marital_status", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("phone_number", StringType(), nullable=True),
        StructField("address_street", StringType(), nullable=True),
        StructField("address_city", StringType(), nullable=True),
        StructField("address_state", StringType(), nullable=True),
        StructField("address_zip_code", StringType(), nullable=True),
        StructField("income_bracket", StringType(), nullable=True),
        StructField("employment_status", StringType(), nullable=True),
        StructField("customer_since", DateType(), nullable=True),
        StructField("customer_status", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

ACCOUNT_SCHEMA = StructType(
    [
        StructField("account_id", IntegerType(), nullable=False),
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("branch_id", IntegerType(), nullable=False),
        StructField("account_number", StringType(), nullable=False),
        StructField("account_type", StringType(), nullable=False),
        StructField("opening_date", DateType(), nullable=True),
        StructField("closing_date", DateType(), nullable=True),
        StructField("account_status", StringType(), nullable=False),
        StructField("current_balance", DecimalType(18, 2), nullable=True),
        StructField("currency_code", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

LOAN_CONTRACT_SCHEMA = StructType(
    [
        StructField("contract_id", IntegerType(), nullable=False),
        StructField("account_id", IntegerType(), nullable=False),
        StructField("product_id", IntegerType(), nullable=False),
        StructField("contract_number", StringType(), nullable=False),
        StructField("contract_date", DateType(), nullable=False),
        StructField("maturity_date", DateType(), nullable=True),
        StructField("principal_amount", DecimalType(18, 2), nullable=False),
        StructField("interest_rate", DecimalType(8, 4), nullable=True),
        StructField("total_installments", IntegerType(), nullable=True),
        StructField("outstanding_balance", DecimalType(18, 2), nullable=True),
        StructField("contract_status", StringType(), nullable=False),
        StructField("collateral_type", StringType(), nullable=True),
        StructField("collateral_value", DecimalType(18, 2), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

PAYMENT_SCHEDULE_SCHEMA = StructType(
    [
        StructField("schedule_id", IntegerType(), nullable=False),
        StructField("contract_id", IntegerType(), nullable=False),
        StructField("installment_number", IntegerType(), nullable=False),
        StructField("due_date", DateType(), nullable=False),
        StructField("principal_due", DecimalType(18, 2), nullable=False),
        StructField("interest_due", DecimalType(18, 2), nullable=False),
        StructField("total_due", DecimalType(18, 2), nullable=False),
        StructField("schedule_status", StringType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

PAYMENT_TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", IntegerType(), nullable=False),
        StructField("schedule_id", IntegerType(), nullable=False),
        StructField("contract_id", IntegerType(), nullable=False),
        StructField("payment_date", DateType(), nullable=False),
        StructField("amount_paid", DecimalType(18, 2), nullable=False),
        StructField("payment_method", StringType(), nullable=True),
        StructField("days_overdue", IntegerType(), nullable=True),
        StructField("penalty_amount", DecimalType(18, 2), nullable=True),
        StructField("transaction_status", StringType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=True),
    ]
)

CREDIT_SCORE_HISTORY_SCHEMA = StructType(
    [
        StructField("score_id", IntegerType(), nullable=False),
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("score_date", DateType(), nullable=False),
        StructField("score_value", IntegerType(), nullable=False),
        StructField("score_provider", StringType(), nullable=True),
        StructField("score_model", StringType(), nullable=True),
        StructField("risk_category", StringType(), nullable=True),
        StructField("assessment_reason", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
    ]
)

BRANCH_SCHEMA = StructType(
    [
        StructField("branch_id", IntegerType(), nullable=False),
        StructField("branch_code", StringType(), nullable=False),
        StructField("branch_name", StringType(), nullable=False),
        StructField("region", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("state", StringType(), nullable=True),
        StructField("manager_name", StringType(), nullable=True),
        StructField("opening_date", DateType(), nullable=True),
        StructField("branch_status", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

PRODUCT_SCHEMA = StructType(
    [
        StructField("product_id", IntegerType(), nullable=False),
        StructField("product_code", StringType(), nullable=False),
        StructField("product_name", StringType(), nullable=False),
        StructField("product_category", StringType(), nullable=False),
        StructField("min_rate", DecimalType(8, 4), nullable=True),
        StructField("max_rate", DecimalType(8, 4), nullable=True),
        StructField("min_term_months", IntegerType(), nullable=True),
        StructField("max_term_months", IntegerType(), nullable=True),
        StructField("max_amount", DecimalType(18, 2), nullable=True),
        StructField("product_status", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("updated_at", TimestampType(), nullable=True),
    ]
)

SOURCE_SCHEMAS = {
    "Customer": CUSTOMER_SCHEMA,
    "Account": ACCOUNT_SCHEMA,
    "LoanContract": LOAN_CONTRACT_SCHEMA,
    "PaymentSchedule": PAYMENT_SCHEDULE_SCHEMA,
    "PaymentTransaction": PAYMENT_TRANSACTION_SCHEMA,
    "CreditScoreHistory": CREDIT_SCORE_HISTORY_SCHEMA,
    "Branch": BRANCH_SCHEMA,
    "Product": PRODUCT_SCHEMA,
}
