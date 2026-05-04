"""
Synthetic data generator for Credit & Risk domain.

Generates realistic financial data simulating the SQL Server source system.
Uses Faker with Brazilian locale to produce CPFs, names, and addresses consistent
with a Brazilian financial institution scenario.
"""

import random
from datetime import date, datetime, timedelta
from decimal import Decimal

from faker import Faker
from pyspark.sql import SparkSession

from src.schemas.source_schemas import SOURCE_SCHEMAS
from src.utils.constants import (
    VALID_ACCOUNT_STATUSES,
    VALID_CONTRACT_STATUSES,
    VALID_CUSTOMER_STATUSES,
    VALID_EMPLOYMENT_STATUSES,
    VALID_INCOME_BRACKETS,
    VALID_MARITAL_STATUSES,
    VALID_PAYMENT_STATUSES,
    VALID_SCHEDULE_STATUSES,
)

fake = Faker("pt_BR")
Faker.seed(42)
random.seed(42)

# --- Configuration ---
NUM_CUSTOMERS = 500
NUM_BRANCHES = 20
NUM_PRODUCTS = 10
NUM_ACCOUNTS = 600
NUM_CONTRACTS = 800
NUM_SCORES_PER_CUSTOMER = 4
INSTALLMENTS_PER_CONTRACT = 12


def _random_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, max(delta, 1)))


def _random_datetime(start: date, end: date) -> datetime:
    d = _random_date(start, end)
    return datetime(d.year, d.month, d.day, random.randint(0, 23), random.randint(0, 59), random.randint(0, 59))


def generate_branches() -> list[dict]:
    branches = []
    states = ["SP", "RJ", "MG", "RS", "PR", "BA", "SC", "GO", "PE", "CE"]
    for i in range(1, NUM_BRANCHES + 1):
        state = random.choice(states)
        branches.append(
            {
                "branch_id": i,
                "branch_code": f"AG{i:04d}",
                "branch_name": f"Agência {fake.city()} {i}",
                "region": random.choice(["Sudeste", "Sul", "Nordeste", "Centro-Oeste", "Norte"]),
                "city": fake.city(),
                "state": state,
                "manager_name": fake.name(),
                "opening_date": _random_date(date(2005, 1, 1), date(2020, 12, 31)),
                "branch_status": random.choices(["ACTIVE", "INACTIVE"], weights=[0.9, 0.1])[0],
                "created_at": _random_datetime(date(2005, 1, 1), date(2020, 12, 31)),
                "updated_at": _random_datetime(date(2021, 1, 1), date(2024, 6, 30)),
            }
        )
    return branches


def generate_products() -> list[dict]:
    product_defs = [
        ("CRED_PESSOAL", "Crédito Pessoal", "PERSONAL_LOAN"),
        ("CRED_CONSIG", "Crédito Consignado", "PAYROLL_LOAN"),
        ("CRED_IMOB", "Crédito Imobiliário", "MORTGAGE"),
        ("CRED_VEIC", "Crédito Veicular", "AUTO_LOAN"),
        ("CRED_RURAL", "Crédito Rural", "AGRI_LOAN"),
        ("CAPITAL_GIRO", "Capital de Giro", "WORKING_CAPITAL"),
        ("CHEQUE_ESP", "Cheque Especial", "OVERDRAFT"),
        ("CARTAO_CRED", "Cartão de Crédito", "CREDIT_CARD"),
        ("ANTECIP_REC", "Antecipação de Recebíveis", "RECEIVABLES"),
        ("MICROCRED", "Microcrédito", "MICROCREDIT"),
    ]
    products = []
    for i, (code, name, category) in enumerate(product_defs, 1):
        min_rate = round(random.uniform(0.005, 0.025), 4)
        products.append(
            {
                "product_id": i,
                "product_code": code,
                "product_name": name,
                "product_category": category,
                "min_rate": Decimal(str(min_rate)),
                "max_rate": Decimal(str(round(min_rate + random.uniform(0.005, 0.03), 4))),
                "min_term_months": random.choice([3, 6, 12]),
                "max_term_months": random.choice([24, 36, 48, 60, 120, 240, 360]),
                "max_amount": Decimal(str(random.choice([10000, 50000, 100000, 500000, 1000000, 5000000]))),
                "product_status": random.choices(["ACTIVE", "INACTIVE"], weights=[0.85, 0.15])[0],
                "created_at": _random_datetime(date(2010, 1, 1), date(2020, 12, 31)),
                "updated_at": _random_datetime(date(2021, 1, 1), date(2024, 6, 30)),
            }
        )
    return products


def generate_customers() -> list[dict]:
    customers = []
    for i in range(1, NUM_CUSTOMERS + 1):
        gender = random.choice(["M", "F"])
        created = _random_datetime(date(2010, 1, 1), date(2023, 6, 30))
        customers.append(
            {
                "customer_id": i,
                "cpf": fake.cpf().replace(".", "").replace("-", ""),
                "full_name": fake.name_male() if gender == "M" else fake.name_female(),
                "date_of_birth": _random_date(date(1955, 1, 1), date(2000, 12, 31)),
                "gender": gender,
                "marital_status": random.choice(VALID_MARITAL_STATUSES),
                "email": fake.email(),
                "phone_number": fake.phone_number(),
                "address_street": fake.street_address(),
                "address_city": fake.city(),
                "address_state": fake.state_abbr(),
                "address_zip_code": fake.postcode(),
                "income_bracket": random.choice(VALID_INCOME_BRACKETS),
                "employment_status": random.choice(VALID_EMPLOYMENT_STATUSES),
                "customer_since": created.date(),
                "customer_status": random.choices(VALID_CUSTOMER_STATUSES, weights=[0.7, 0.15, 0.1, 0.05])[0],
                "created_at": created,
                "updated_at": _random_datetime(date(2023, 7, 1), date(2024, 6, 30)),
            }
        )
    return customers


def generate_accounts(customers: list[dict], branches: list[dict]) -> list[dict]:
    accounts = []
    customer_ids = [c["customer_id"] for c in customers]
    branch_ids = [b["branch_id"] for b in branches]
    for i in range(1, NUM_ACCOUNTS + 1):
        opening = _random_date(date(2012, 1, 1), date(2024, 1, 31))
        status = random.choices(VALID_ACCOUNT_STATUSES, weights=[0.7, 0.1, 0.15, 0.05])[0]
        accounts.append(
            {
                "account_id": i,
                "customer_id": random.choice(customer_ids),
                "branch_id": random.choice(branch_ids),
                "account_number": f"{random.randint(10000, 99999)}-{random.randint(0, 9)}",
                "account_type": random.choice(["CHECKING", "SAVINGS", "INVESTMENT"]),
                "opening_date": opening,
                "closing_date": _random_date(opening, date(2024, 6, 30)) if status == "CLOSED" else None,
                "account_status": status,
                "current_balance": Decimal(str(round(random.uniform(0, 500000), 2))),
                "currency_code": "BRL",
                "created_at": _random_datetime(date(2012, 1, 1), date(2024, 1, 31)),
                "updated_at": _random_datetime(date(2024, 1, 1), date(2024, 6, 30)),
            }
        )
    return accounts


def generate_loan_contracts(accounts: list[dict], products: list[dict]) -> list[dict]:
    contracts = []
    account_ids = [a["account_id"] for a in accounts]
    product_ids = [p["product_id"] for p in products]
    for i in range(1, NUM_CONTRACTS + 1):
        contract_date = _random_date(date(2018, 1, 1), date(2024, 3, 31))
        term_months = random.choice([6, 12, 24, 36, 48, 60])
        maturity = contract_date + timedelta(days=term_months * 30)
        principal = Decimal(str(round(random.uniform(1000, 500000), 2)))
        status = random.choices(VALID_CONTRACT_STATUSES, weights=[0.5, 0.2, 0.1, 0.1, 0.1])[0]
        outstanding = (
            Decimal("0.00")
            if status == "CLOSED"
            else Decimal(str(round(float(principal) * random.uniform(0.1, 1.0), 2)))
        )
        contracts.append(
            {
                "contract_id": i,
                "account_id": random.choice(account_ids),
                "product_id": random.choice(product_ids),
                "contract_number": f"CTR-{i:06d}",
                "contract_date": contract_date,
                "maturity_date": maturity,
                "principal_amount": principal,
                "interest_rate": Decimal(str(round(random.uniform(0.008, 0.045), 4))),
                "total_installments": term_months,
                "outstanding_balance": outstanding,
                "contract_status": status,
                "collateral_type": random.choice([None, "VEHICLE", "REAL_ESTATE", "SECURITIES", "PAYROLL"]),
                "collateral_value": (
                    Decimal(str(round(float(principal) * random.uniform(1.0, 2.0), 2)))
                    if random.random() > 0.4
                    else None
                ),
                "created_at": _random_datetime(date(2018, 1, 1), date(2024, 3, 31)),
                "updated_at": _random_datetime(date(2024, 1, 1), date(2024, 6, 30)),
            }
        )
    return contracts


def generate_payment_schedules(contracts: list[dict]) -> list[dict]:
    schedules = []
    schedule_id = 1
    for contract in contracts:
        installments = contract["total_installments"] or INSTALLMENTS_PER_CONTRACT
        monthly_principal = float(contract["principal_amount"]) / installments
        monthly_interest = float(contract["principal_amount"]) * float(contract["interest_rate"] or Decimal("0.02"))
        for inst in range(1, min(installments + 1, INSTALLMENTS_PER_CONTRACT + 1)):
            due = contract["contract_date"] + timedelta(days=30 * inst)
            principal_due = round(monthly_principal, 2)
            interest_due = round(monthly_interest * (1 - inst / (installments + 1)), 2)
            total_due = round(principal_due + interest_due, 2)
            if contract["contract_status"] == "CLOSED":
                status = "PAID"
            elif due < date(2024, 4, 1):
                status = random.choices(VALID_SCHEDULE_STATUSES, weights=[0.05, 0.7, 0.15, 0.1])[0]
            else:
                status = "PENDING"
            schedules.append(
                {
                    "schedule_id": schedule_id,
                    "contract_id": contract["contract_id"],
                    "installment_number": inst,
                    "due_date": due,
                    "principal_due": Decimal(str(principal_due)),
                    "interest_due": Decimal(str(max(interest_due, 0))),
                    "total_due": Decimal(str(max(total_due, 0))),
                    "schedule_status": status,
                    "created_at": _random_datetime(date(2018, 1, 1), date(2024, 3, 31)),
                    "updated_at": _random_datetime(date(2024, 1, 1), date(2024, 6, 30)),
                }
            )
            schedule_id += 1
    return schedules


def generate_payment_transactions(schedules: list[dict]) -> list[dict]:
    transactions = []
    tx_id = 1
    paid_statuses = {"PAID", "PARTIALLY_PAID"}
    for sched in schedules:
        if sched["schedule_status"] not in paid_statuses:
            continue
        if random.random() > 0.85:
            continue
        days_overdue = random.choices(
            [0, 0, 0, random.randint(1, 30), random.randint(31, 90)], weights=[0.5, 0.2, 0.1, 0.15, 0.05]
        )[0]
        payment_date = sched["due_date"] + timedelta(days=days_overdue)
        amount_paid = float(sched["total_due"]) * (
            1.0 if sched["schedule_status"] == "PAID" else random.uniform(0.3, 0.9)
        )
        penalty = round(float(sched["total_due"]) * 0.02 * days_overdue / 30, 2) if days_overdue > 0 else 0.0
        transactions.append(
            {
                "transaction_id": tx_id,
                "schedule_id": sched["schedule_id"],
                "contract_id": sched["contract_id"],
                "payment_date": payment_date,
                "amount_paid": Decimal(str(round(amount_paid, 2))),
                "payment_method": random.choice(["PIX", "BOLETO", "DEBITO_AUTOMATICO", "TED", "DOC"]),
                "days_overdue": days_overdue,
                "penalty_amount": Decimal(str(penalty)),
                "transaction_status": random.choices(VALID_PAYMENT_STATUSES, weights=[0.85, 0.05, 0.05, 0.05])[0],
                "created_at": _random_datetime(payment_date, payment_date + timedelta(days=1)),
            }
        )
        tx_id += 1
    return transactions


def generate_credit_score_history(customers: list[dict]) -> list[dict]:
    scores = []
    score_id = 1
    for customer in customers:
        base_score = random.randint(200, 900)
        for j in range(NUM_SCORES_PER_CUSTOMER):
            score_date = _random_date(
                date(2022, 1, 1) + timedelta(days=j * 90),
                date(2022, 3, 31) + timedelta(days=j * 90),
            )
            score_val = max(0, min(1000, base_score + random.randint(-80, 80)))
            if score_val >= 800:
                risk = "LOW"
            elif score_val >= 600:
                risk = "MEDIUM"
            elif score_val >= 400:
                risk = "HIGH"
            elif score_val >= 200:
                risk = "VERY_HIGH"
            else:
                risk = "CRITICAL"
            scores.append(
                {
                    "score_id": score_id,
                    "customer_id": customer["customer_id"],
                    "score_date": score_date,
                    "score_value": score_val,
                    "score_provider": random.choice(["SERASA", "BOA_VISTA", "SPC", "QUOD"]),
                    "score_model": random.choice(["SCORE_V3", "SCORE_V4", "BEHAVIORAL_V2"]),
                    "risk_category": risk,
                    "assessment_reason": random.choice(
                        ["PERIODIC_REVIEW", "NEW_APPLICATION", "LIMIT_INCREASE", "RENEGOTIATION"]
                    ),
                    "created_at": _random_datetime(score_date, score_date + timedelta(days=1)),
                }
            )
            score_id += 1
    return scores


def generate_all_data(spark: SparkSession, output_base_path: str) -> dict[str, str]:
    """
    Generate all synthetic data and write as Parquet files to simulate
    the SQL Server extraction landing zone.

    Returns a dict mapping table name to output path.
    """
    branches = generate_branches()
    products = generate_products()
    customers = generate_customers()
    accounts = generate_accounts(customers, branches)
    contracts = generate_loan_contracts(accounts, products)
    schedules = generate_payment_schedules(contracts)
    transactions = generate_payment_transactions(schedules)
    scores = generate_credit_score_history(customers)

    datasets = {
        "Branch": branches,
        "Product": products,
        "Customer": customers,
        "Account": accounts,
        "LoanContract": contracts,
        "PaymentSchedule": schedules,
        "PaymentTransaction": transactions,
        "CreditScoreHistory": scores,
    }

    output_paths = {}
    for table_name, data in datasets.items():
        schema = SOURCE_SCHEMAS[table_name]
        df = spark.createDataFrame(data, schema=schema)
        path = f"{output_base_path}/{table_name.lower()}"
        df.write.mode("overwrite").parquet(path)
        output_paths[table_name] = path
        print(f"[DataGen] {table_name}: {df.count()} records -> {path}")

    return output_paths
