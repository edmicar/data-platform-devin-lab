"""
Unit tests for source schema definitions.

Validates schema structure, field names, and types for all source tables.
"""

from src.schemas.source_schemas import (
    BRANCH_SCHEMA,
    CREDIT_SCORE_HISTORY_SCHEMA,
    CUSTOMER_SCHEMA,
    LOAN_CONTRACT_SCHEMA,
    PAYMENT_TRANSACTION_SCHEMA,
    PRODUCT_SCHEMA,
    SOURCE_SCHEMAS,
)


class TestSourceSchemas:
    def test_all_tables_present(self):
        expected_tables = [
            "Customer",
            "Account",
            "LoanContract",
            "PaymentSchedule",
            "PaymentTransaction",
            "CreditScoreHistory",
            "Branch",
            "Product",
        ]
        for table in expected_tables:
            assert table in SOURCE_SCHEMAS, f"Missing schema for {table}"

    def test_customer_schema_fields(self):
        field_names = [f.name for f in CUSTOMER_SCHEMA.fields]
        required_fields = [
            "customer_id",
            "cpf",
            "full_name",
            "date_of_birth",
            "gender",
            "email",
            "customer_status",
            "created_at",
            "updated_at",
        ]
        for field in required_fields:
            assert field in field_names, f"Missing field {field} in Customer schema"

    def test_customer_id_not_nullable(self):
        customer_id_field = next(f for f in CUSTOMER_SCHEMA.fields if f.name == "customer_id")
        assert not customer_id_field.nullable

    def test_loan_contract_schema_fields(self):
        field_names = [f.name for f in LOAN_CONTRACT_SCHEMA.fields]
        required_fields = [
            "contract_id",
            "account_id",
            "product_id",
            "principal_amount",
            "interest_rate",
            "contract_status",
            "outstanding_balance",
        ]
        for field in required_fields:
            assert field in field_names, f"Missing field {field} in LoanContract schema"

    def test_payment_transaction_schema_fields(self):
        field_names = [f.name for f in PAYMENT_TRANSACTION_SCHEMA.fields]
        required_fields = [
            "transaction_id",
            "schedule_id",
            "contract_id",
            "payment_date",
            "amount_paid",
            "days_overdue",
            "transaction_status",
        ]
        for field in required_fields:
            assert field in field_names, f"Missing field {field} in PaymentTransaction schema"

    def test_credit_score_schema_fields(self):
        field_names = [f.name for f in CREDIT_SCORE_HISTORY_SCHEMA.fields]
        required_fields = [
            "score_id",
            "customer_id",
            "score_date",
            "score_value",
            "score_provider",
            "risk_category",
        ]
        for field in required_fields:
            assert field in field_names, f"Missing field {field} in CreditScoreHistory schema"

    def test_branch_schema_fields(self):
        field_names = [f.name for f in BRANCH_SCHEMA.fields]
        assert "branch_id" in field_names
        assert "branch_code" in field_names
        assert "branch_name" in field_names

    def test_product_schema_fields(self):
        field_names = [f.name for f in PRODUCT_SCHEMA.fields]
        assert "product_id" in field_names
        assert "product_code" in field_names
        assert "product_category" in field_names
