# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic Data Generator - Credit & Risk
# MAGIC
# MAGIC Generates realistic synthetic data simulating the SQL Server DW extraction.
# MAGIC This notebook is used in **dev/test environments only** to populate the landing zone
# MAGIC with Parquet files that the DLT pipeline will consume.
# MAGIC
# MAGIC ## Parameters
# MAGIC - `output_path`: Landing zone base path (default: `/mnt/landing/sqlserver_dw_credit`)
# MAGIC - `num_customers`: Number of customers to generate (default: 500)

# COMMAND ----------

# MAGIC %pip install faker

# COMMAND ----------

dbutils.widgets.text("output_path", "/mnt/landing/sqlserver_dw_credit", "Landing Zone Path")
dbutils.widgets.text("num_customers", "500", "Number of Customers")

output_path = dbutils.widgets.get("output_path")
num_customers = int(dbutils.widgets.get("num_customers"))

print(f"Output path: {output_path}")
print(f"Number of customers: {num_customers}")

# COMMAND ----------

import sys
sys.path.insert(0, "/Workspace/Repos/data-engineering/data-platform-devin-lab")

from src.data_generator.synthetic_data import generate_all_data

# COMMAND ----------

output_paths = generate_all_data(spark, output_path)

# COMMAND ----------

# Verify generated data
for table_name, path in output_paths.items():
    df = spark.read.parquet(path)
    print(f"{table_name}: {df.count()} records, {len(df.columns)} columns")
    df.printSchema()

# COMMAND ----------

print("Data generation complete. Landing zone populated successfully.")
