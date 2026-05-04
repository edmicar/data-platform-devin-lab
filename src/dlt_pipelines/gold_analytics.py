"""
Gold Layer - DLT Pipeline for Credit Risk Analytics.

Builds the analytical table gold_credit.customer_credit_risk_snapshot
by joining Silver layer tables and computing risk metrics.

Unity Catalog target: lakehouse_finance_dev.gold_credit

Columns:
  - customer_id, cpf, full_name
  - total_active_contracts: count of active loan contracts
  - total_outstanding_balance: sum of outstanding balances across active contracts
  - avg_days_overdue: average days overdue across all payment transactions
  - overdue_installments: count of installments with status OVERDUE
  - latest_credit_score: most recent credit score
  - latest_score_date: date of most recent score
  - risk_classification: derived from latest credit score
  - reference_date: snapshot date (current_date)
"""

try:
    import dlt
except ImportError:
    pass

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.utils.transformations import classify_credit_risk


@dlt.table(
    name="customer_credit_risk_snapshot",
    comment=(
        "Analytical snapshot combining customer, contract, payment, and credit score data "
        "for credit risk assessment. Refreshed per pipeline run."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def gold_customer_credit_risk_snapshot():
    # --- Read Silver tables ---
    customer_df = dlt.read("customer").filter(F.col("is_current") == True)  # noqa: E712
    account_df = dlt.read("account")
    contract_df = dlt.read("loan_contract")
    schedule_df = dlt.read("payment_schedule")
    transaction_df = dlt.read("payment_transaction")
    score_df = dlt.read("credit_score_history").filter(F.col("is_current") == True)  # noqa: E712

    # --- Active contracts per customer ---
    active_contracts = (
        contract_df.filter(F.col("contract_status") == "ACTIVE")
        .join(account_df, on="account_id", how="inner")
        .groupBy("customer_id")
        .agg(
            F.count("contract_id").alias("total_active_contracts"),
            F.sum("outstanding_balance").alias("total_outstanding_balance"),
        )
    )

    # --- Overdue installments per customer ---
    overdue_installments = (
        schedule_df.filter(F.col("schedule_status") == "OVERDUE")
        .join(contract_df, on="contract_id", how="inner")
        .join(account_df, on="account_id", how="inner")
        .groupBy("customer_id")
        .agg(F.count("schedule_id").alias("overdue_installments"))
    )

    # --- Average days overdue per customer ---
    avg_overdue = (
        transaction_df.join(contract_df, on="contract_id", how="inner")
        .join(account_df, on="account_id", how="inner")
        .groupBy("customer_id")
        .agg(
            F.round(F.avg("days_overdue"), 2).alias("avg_days_overdue"),
            F.sum("penalty_amount").alias("total_penalty_amount"),
        )
    )

    # --- Latest credit score per customer ---
    score_window = Window.partitionBy("customer_id").orderBy(F.col("score_date").desc())
    latest_score = (
        score_df.withColumn("_rn", F.row_number().over(score_window))
        .filter(F.col("_rn") == 1)
        .select(
            "customer_id",
            F.col("score_value").alias("latest_credit_score"),
            F.col("score_date").alias("latest_score_date"),
            F.col("score_provider").alias("latest_score_provider"),
        )
    )

    # --- Build snapshot ---
    snapshot = (
        customer_df.select(
            "customer_id",
            "cpf",
            "full_name",
            "income_bracket",
            "employment_status",
            "customer_status",
            "customer_since",
        )
        .join(active_contracts, on="customer_id", how="left")
        .join(overdue_installments, on="customer_id", how="left")
        .join(avg_overdue, on="customer_id", how="left")
        .join(latest_score, on="customer_id", how="left")
        .withColumn("total_active_contracts", F.coalesce(F.col("total_active_contracts"), F.lit(0)))
        .withColumn("total_outstanding_balance", F.coalesce(F.col("total_outstanding_balance"), F.lit(0.0)))
        .withColumn("overdue_installments", F.coalesce(F.col("overdue_installments"), F.lit(0)))
        .withColumn("avg_days_overdue", F.coalesce(F.col("avg_days_overdue"), F.lit(0.0)))
        .withColumn("total_penalty_amount", F.coalesce(F.col("total_penalty_amount"), F.lit(0.0)))
        .withColumn("risk_classification", classify_credit_risk("latest_credit_score"))
        .withColumn("reference_date", F.current_date())
        .select(
            "customer_id",
            "cpf",
            "full_name",
            "income_bracket",
            "employment_status",
            "customer_status",
            "customer_since",
            "total_active_contracts",
            "total_outstanding_balance",
            "avg_days_overdue",
            "overdue_installments",
            "total_penalty_amount",
            "latest_credit_score",
            "latest_score_date",
            "latest_score_provider",
            "risk_classification",
            "reference_date",
        )
    )

    return snapshot
