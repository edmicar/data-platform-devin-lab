# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Report - Credit & Risk Pipeline
# MAGIC
# MAGIC Post-pipeline data quality validation report.
# MAGIC Queries the Gold layer and DLT event logs to produce a summary.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "lakehouse_finance_dev"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer: Customer Credit Risk Snapshot

# COMMAND ----------

snapshot_df = spark.table(f"{CATALOG}.gold_credit.customer_credit_risk_snapshot")

print(f"Total customers in snapshot: {snapshot_df.count()}")

# Risk distribution
print("\n--- Risk Classification Distribution ---")
snapshot_df.groupBy("risk_classification").agg(
    F.count("*").alias("count"),
    F.round(F.avg("total_outstanding_balance"), 2).alias("avg_outstanding"),
    F.round(F.avg("avg_days_overdue"), 2).alias("avg_days_overdue"),
    F.round(F.avg("latest_credit_score"), 0).alias("avg_score"),
).orderBy("risk_classification").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Completeness

# COMMAND ----------

# Check null rates in critical columns
critical_columns = [
    "customer_id", "cpf", "full_name", "latest_credit_score",
    "risk_classification", "total_active_contracts",
]

total = snapshot_df.count()
for col_name in critical_columns:
    null_count = snapshot_df.filter(F.col(col_name).isNull()).count()
    null_pct = round(null_count / total * 100, 2) if total > 0 else 0
    print(f"{col_name}: {null_count} nulls ({null_pct}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer Record Counts

# COMMAND ----------

silver_tables = [
    "customer", "account", "loan_contract", "payment_schedule",
    "payment_transaction", "credit_score_history", "branch", "product",
]

print("--- Silver Layer Record Counts ---")
for table in silver_tables:
    try:
        count = spark.table(f"{CATALOG}.silver_credit.{table}").count()
        print(f"  {table}: {count}")
    except Exception as e:
        print(f"  {table}: ERROR - {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer Record Counts

# COMMAND ----------

bronze_tables = [
    "raw_customer", "raw_account", "raw_loan_contract", "raw_payment_schedule",
    "raw_payment_transaction", "raw_credit_score_history", "raw_branch", "raw_product",
]

print("--- Bronze Layer Record Counts ---")
for table in bronze_tables:
    try:
        count = spark.table(f"{CATALOG}.bronze_credit.{table}").count()
        print(f"  {table}: {count}")
    except Exception as e:
        print(f"  {table}: ERROR - {e}")

# COMMAND ----------

print("\nData Quality Report complete.")
