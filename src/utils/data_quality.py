"""
Data Quality rules for DLT Expectations in the Credit & Risk migration.

Each rule is defined as a dict compatible with DLT @dlt.expect / @dlt.expect_all.
Rules are organized by table and severity (warn vs. drop vs. fail).
"""

from src.utils.constants import (
    CREDIT_SCORE_MAX,
    CREDIT_SCORE_MIN,
    VALID_ACCOUNT_STATUSES,
    VALID_CONTRACT_STATUSES,
    VALID_CUSTOMER_STATUSES,
    VALID_PAYMENT_STATUSES,
    VALID_SCHEDULE_STATUSES,
)


def _in_list_expr(column: str, valid_values: list[str]) -> str:
    values_str = ", ".join(f"'{v}'" for v in valid_values)
    return f"{column} IN ({values_str})"


# --- Customer ---
CUSTOMER_EXPECTATIONS = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_cpf_not_null": "cpf IS NOT NULL",
    "valid_cpf_length": "LENGTH(cpf) = 11",
    "valid_customer_status": _in_list_expr("customer_status", VALID_CUSTOMER_STATUSES),
    "valid_full_name": "full_name IS NOT NULL AND LENGTH(TRIM(full_name)) > 0",
}

CUSTOMER_QUARANTINE_RULES = {
    "quarantine_null_customer_id": "customer_id IS NOT NULL",
    "quarantine_null_cpf": "cpf IS NOT NULL",
}

# --- Account ---
ACCOUNT_EXPECTATIONS = {
    "valid_account_id": "account_id IS NOT NULL",
    "valid_account_customer_id": "customer_id IS NOT NULL",
    "valid_account_number": "account_number IS NOT NULL",
    "valid_account_status": _in_list_expr("account_status", VALID_ACCOUNT_STATUSES),
    "valid_account_balance": "current_balance >= 0 OR current_balance IS NULL",
}

# --- Loan Contract ---
LOAN_CONTRACT_EXPECTATIONS = {
    "valid_contract_id": "contract_id IS NOT NULL",
    "valid_contract_account_id": "account_id IS NOT NULL",
    "valid_contract_product_id": "product_id IS NOT NULL",
    "valid_principal_amount": "principal_amount > 0",
    "valid_contract_status": _in_list_expr("contract_status", VALID_CONTRACT_STATUSES),
    "valid_interest_rate": "interest_rate >= 0 OR interest_rate IS NULL",
    "valid_outstanding_balance": "outstanding_balance >= 0 OR outstanding_balance IS NULL",
}

# --- Payment Schedule ---
PAYMENT_SCHEDULE_EXPECTATIONS = {
    "valid_schedule_id": "schedule_id IS NOT NULL",
    "valid_schedule_contract_id": "contract_id IS NOT NULL",
    "valid_total_due": "total_due >= 0",
    "valid_schedule_status": _in_list_expr("schedule_status", VALID_SCHEDULE_STATUSES),
    "valid_principal_due": "principal_due >= 0",
    "valid_interest_due": "interest_due >= 0",
}

# --- Payment Transaction ---
PAYMENT_TRANSACTION_EXPECTATIONS = {
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_transaction_schedule_id": "schedule_id IS NOT NULL",
    "valid_transaction_contract_id": "contract_id IS NOT NULL",
    "valid_amount_paid": "amount_paid >= 0",
    "valid_transaction_status": _in_list_expr("transaction_status", VALID_PAYMENT_STATUSES),
    "valid_penalty_non_negative": "penalty_amount >= 0 OR penalty_amount IS NULL",
}

# --- Credit Score History ---
CREDIT_SCORE_EXPECTATIONS = {
    "valid_score_id": "score_id IS NOT NULL",
    "valid_score_customer_id": "customer_id IS NOT NULL",
    "valid_score_date": "score_date IS NOT NULL",
    "valid_score_range": f"score_value >= {CREDIT_SCORE_MIN} AND score_value <= {CREDIT_SCORE_MAX}",
    "valid_score_value_not_null": "score_value IS NOT NULL",
}

# --- Branch ---
BRANCH_EXPECTATIONS = {
    "valid_branch_id": "branch_id IS NOT NULL",
    "valid_branch_code": "branch_code IS NOT NULL",
    "valid_branch_name": "branch_name IS NOT NULL AND LENGTH(TRIM(branch_name)) > 0",
}

# --- Product ---
PRODUCT_EXPECTATIONS = {
    "valid_product_id": "product_id IS NOT NULL",
    "valid_product_code": "product_code IS NOT NULL",
    "valid_product_name": "product_name IS NOT NULL",
    "valid_rate_range": "min_rate <= max_rate OR min_rate IS NULL OR max_rate IS NULL",
}

ALL_EXPECTATIONS = {
    "Customer": CUSTOMER_EXPECTATIONS,
    "Account": ACCOUNT_EXPECTATIONS,
    "LoanContract": LOAN_CONTRACT_EXPECTATIONS,
    "PaymentSchedule": PAYMENT_SCHEDULE_EXPECTATIONS,
    "PaymentTransaction": PAYMENT_TRANSACTION_EXPECTATIONS,
    "CreditScoreHistory": CREDIT_SCORE_EXPECTATIONS,
    "Branch": BRANCH_EXPECTATIONS,
    "Product": PRODUCT_EXPECTATIONS,
}
