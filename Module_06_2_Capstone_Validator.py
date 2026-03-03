# Databricks notebook source
# MAGIC %md
# MAGIC # Module 6.2: Capstone Validator
# MAGIC 
# MAGIC Run this notebook **ONLY** after you have completed all the steps in `Module_06_1_Capstone_Instructions`.
# MAGIC 
# MAGIC This script will act as your automated QA tester. It will check your Bronze, Silver, and Gold tables to ensure they meet the business requirements.

# COMMAND ----------

import pyspark.sql.functions as F

# Paths defined in the instructions
base_path = "/tmp/training/capstone/"
bronze_table_path = base_path + "bronze_orders"
silver_table_path = base_path + "silver_orders"
gold_table_path = base_path + "gold_daily_summary"

def print_result(step, success, message):
    icon = "✅" if success else "❌"
    print(f"{icon} Step {step}: {message}")

all_passed = True

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Validating Bronze Layer

# COMMAND ----------

try:
    df_bronze = spark.read.format("delta").load(bronze_table_path)
    count_bronze = df_bronze.count()
    assert count_bronze == 300, f"Expected 300 total raw records, found {count_bronze}."
    print_result("Bronze", True, "Bronze table loaded successfully with correct record count.")
except Exception as e:
    print_result("Bronze", False, f"Failed: {str(e)}")
    all_passed = False

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Validating Silver Layer

# COMMAND ----------

try:
    df_silver = spark.read.format("delta").load(silver_table_path)
    
    # Check for null order_ids
    null_ids = df_silver.filter(F.col("order_id").isNull()).count()
    assert null_ids == 0, f"Found {null_ids} records with null order_id. They should be filtered out."
    
    # Check for Cancelled status
    cancelled = df_silver.filter(F.col("status") == "Cancelled").count()
    assert cancelled == 0, f"Found {cancelled} cancelled records. They should be filtered out."
    
    print_result("Silver", True, "Silver table loaded successfully. Cleansing rules applied correctly.")
except Exception as e:
    print_result("Silver", False, f"Failed: {str(e)}")
    all_passed = False

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Validating Gold Layer

# COMMAND ----------

try:
    df_gold = spark.read.format("delta").load(gold_table_path)
    columns = df_gold.columns
    
    assert "order_date" in columns, "Missing 'order_date' column."
    
    # Check if aggregation was done (there should be exactly 3 rows, one for each date)
    days_count = df_gold.count()
    assert days_count == 3, f"Expected exactly 3 rows (one per day), found {days_count}."
    
    print_result("Gold", True, "Gold table loaded successfully. Aggregations look correct.")
except Exception as e:
    print_result("Gold", False, f"Failed: {str(e)}")
    all_passed = False

# COMMAND ----------

# MAGIC %md
# MAGIC ### Final Verdict

# COMMAND ----------

print("-" * 30)
if all_passed:
    print("🏆 CONGRATULATIONS! You have successfully built a Medallion Architecture pipeline in Databricks!")
    print("Next step: Try converting your code in Notebook 6.1 into three separate notebooks and stringing them together using Databricks Workflows (Jobs).")
else:
    print("⚠️ Some validation checks failed. Please review the errors above, fix your code in Notebook 6.1, and try again.")
