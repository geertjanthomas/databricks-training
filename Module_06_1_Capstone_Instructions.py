# Databricks notebook source
# MAGIC %md
# MAGIC # Module 6.1: Capstone Project - The Medallion Architecture
# MAGIC 
# MAGIC Welcome to your final project! You will now apply everything you've learned about PySpark, Delta Lake, and Orchestration to build an end-to-end data pipeline using the **Medallion Architecture**.
# MAGIC 
# MAGIC ### The Scenario
# MAGIC You work for an e-commerce company. The web application drops raw JSON files containing daily orders into a data lake folder. 
# MAGIC 
# MAGIC Your goal is to build a 3-stage pipeline:
# MAGIC 1.  **Bronze Layer:** Ingest the raw JSON files into a Delta table "as-is" to maintain a historical archive.
# MAGIC 2.  **Silver Layer:** Cleanse the Bronze data. Filter out invalid records (e.g., missing Order IDs), enforce a strict schema, and deduplicate if necessary.
# MAGIC 3.  **Gold Layer:** Aggregate the Silver data to create a `Daily_Sales_Summary` table that Power BI will query.
# MAGIC 
# MAGIC ### Orchestration
# MAGIC Once you have written the code to process these layers, you will use **Databricks Workflows** to schedule this pipeline to run daily.

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
# This cell generates the "raw" incoming data that your pipeline will process.
import os
import json
import random
from datetime import datetime, timedelta

base_path = "/tmp/training/capstone/"
raw_landing_zone = base_path + "landing_zone/"

# Clean up any previous runs
dbutils.fs.rm(base_path, True)
dbutils.fs.mkdirs(raw_landing_zone)

# Generate 3 "days" worth of raw JSON data
start_date = datetime(2023, 10, 1)

for day_offset in range(3):
    current_date = start_date + timedelta(days=day_offset)
    file_path = raw_landing_zone + f"orders_{current_date.strftime('%Y%m%d')}.json"
    
    daily_records = []
    for _ in range(100):
        record = {
            "order_id": random.randint(1000, 9999) if random.random() > 0.05 else None, # 5% chance of missing ID
            "customer_id": random.randint(1, 500),
            "order_date": current_date.strftime('%Y-%m-%d'),
            "amount": round(random.uniform(10.0, 500.0), 2),
            "status": random.choice(["Completed", "Pending", "Cancelled"])
        }
        daily_records.append(record)
    
    # Write to simulated landing zone
    dbutils.fs.put(file_path, "
".join([json.dumps(r) for r in daily_records]), overwrite=True)

print(f"✅ Setup complete. Raw JSON files generated in: {raw_landing_zone}")
display(dbutils.fs.ls(raw_landing_zone))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Step 1: The Bronze Layer (Ingestion)
# MAGIC 
# MAGIC **Task:** Read the JSON files from `raw_landing_zone` and save them as a Delta table named `bronze_orders`.

# COMMAND ----------

# TODO: Ingest JSON to Bronze Delta Table

bronze_table_path = base_path + "bronze_orders"

# Hint: spark.read.json(path) -> df.write.format("delta").save(bronze_table_path)
# --- YOUR CODE HERE ---


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Step 2: The Silver Layer (Cleansing)
# MAGIC 
# MAGIC **Task:** Read the `bronze_orders` table. Perform the following transformations:
# MAGIC 1.  Filter out any rows where `order_id` is null.
# MAGIC 2.  Filter out any rows where `status` is 'Cancelled'.
# MAGIC 3.  Save the clean DataFrame as a Delta table named `silver_orders`.

# COMMAND ----------

# TODO: Cleanse Bronze to Silver Delta Table

silver_table_path = base_path + "silver_orders"

# --- YOUR CODE HERE ---


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Step 3: The Gold Layer (Aggregation)
# MAGIC 
# MAGIC **Task:** Read the `silver_orders` table. Create an aggregated table that shows the `Total_Sales_Amount` and `Order_Count` grouped by `order_date`.
# MAGIC Save this as a Delta table named `gold_daily_summary`.

# COMMAND ----------

# TODO: Aggregate Silver to Gold Delta Table

gold_table_path = base_path + "gold_daily_summary"

# --- YOUR CODE HERE ---


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Step 4: Validation
# MAGIC 
# MAGIC Once you have completed all three steps, open the **Module_06_2_Capstone_Validator** notebook and run it to verify your pipeline was built correctly.
