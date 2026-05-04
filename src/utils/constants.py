"""
Constants and configuration for the Credit & Risk Lakehouse migration.

Unity Catalog structure:
  Catalog:  lakehouse_finance_dev
  Schemas:  bronze_credit, silver_credit, gold_credit
"""

# Unity Catalog
CATALOG = "lakehouse_finance_dev"
BRONZE_SCHEMA = "bronze_credit"
SILVER_SCHEMA = "silver_credit"
GOLD_SCHEMA = "gold_credit"

# Source system identifier
SOURCE_SYSTEM = "SQLSERVER_DW_CREDIT"
SOURCE_DATABASE = "CreditRiskDW"

# Landing zone paths (DBFS / S3)
LANDING_ZONE_BASE = "/mnt/landing/sqlserver_dw_credit"
CHECKPOINT_BASE = "/mnt/checkpoints/credit_risk"

# Table mapping: source SQL Server table -> Lakehouse target
TABLE_MAPPING = {
    "Customer": {
        "source_table": "dbo.Customer",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_customer",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.customer",
        "landing_path": f"{LANDING_ZONE_BASE}/customer",
        "scd_type": 2,
    },
    "Account": {
        "source_table": "dbo.Account",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_account",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.account",
        "landing_path": f"{LANDING_ZONE_BASE}/account",
        "scd_type": 1,
    },
    "LoanContract": {
        "source_table": "dbo.LoanContract",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_loan_contract",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.loan_contract",
        "landing_path": f"{LANDING_ZONE_BASE}/loan_contract",
        "scd_type": 1,
    },
    "PaymentSchedule": {
        "source_table": "dbo.PaymentSchedule",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_payment_schedule",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.payment_schedule",
        "landing_path": f"{LANDING_ZONE_BASE}/payment_schedule",
        "scd_type": 1,
    },
    "PaymentTransaction": {
        "source_table": "dbo.PaymentTransaction",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_payment_transaction",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.payment_transaction",
        "landing_path": f"{LANDING_ZONE_BASE}/payment_transaction",
        "scd_type": 1,
    },
    "CreditScoreHistory": {
        "source_table": "dbo.CreditScoreHistory",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_credit_score_history",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.credit_score_history",
        "landing_path": f"{LANDING_ZONE_BASE}/credit_score_history",
        "scd_type": 2,
    },
    "Branch": {
        "source_table": "dbo.Branch",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_branch",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.branch",
        "landing_path": f"{LANDING_ZONE_BASE}/branch",
        "scd_type": 1,
    },
    "Product": {
        "source_table": "dbo.Product",
        "bronze_table": f"{CATALOG}.{BRONZE_SCHEMA}.raw_product",
        "silver_table": f"{CATALOG}.{SILVER_SCHEMA}.product",
        "landing_path": f"{LANDING_ZONE_BASE}/product",
        "scd_type": 1,
    },
}

# Valid domain values for data quality
VALID_CONTRACT_STATUSES = ["ACTIVE", "CLOSED", "DEFAULT", "RENEGOTIATED", "WRITTEN_OFF"]
VALID_PAYMENT_STATUSES = ["COMPLETED", "PENDING", "FAILED", "REVERSED"]
VALID_CUSTOMER_STATUSES = ["ACTIVE", "INACTIVE", "BLOCKED", "CLOSED"]
VALID_ACCOUNT_STATUSES = ["ACTIVE", "INACTIVE", "CLOSED", "FROZEN"]
VALID_SCHEDULE_STATUSES = ["PENDING", "PAID", "OVERDUE", "PARTIALLY_PAID"]
VALID_RISK_CATEGORIES = ["LOW", "MEDIUM", "HIGH", "VERY_HIGH", "CRITICAL"]
VALID_GENDERS = ["M", "F", "O"]
VALID_MARITAL_STATUSES = ["SINGLE", "MARRIED", "DIVORCED", "WIDOWED"]
VALID_EMPLOYMENT_STATUSES = ["EMPLOYED", "SELF_EMPLOYED", "UNEMPLOYED", "RETIRED"]
VALID_INCOME_BRACKETS = ["A", "B", "C", "D", "E"]

CREDIT_SCORE_MIN = 0
CREDIT_SCORE_MAX = 1000

# Risk classification thresholds (based on credit score)
RISK_CLASSIFICATION = {
    (800, 1000): "LOW",
    (600, 799): "MEDIUM",
    (400, 599): "HIGH",
    (200, 399): "VERY_HIGH",
    (0, 199): "CRITICAL",
}
