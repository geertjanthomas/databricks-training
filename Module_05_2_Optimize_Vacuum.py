# Databricks notebook source
# MAGIC %md
# MAGIC # Module 5.2: The OPTIMIZE and VACUUM Commands
# MAGIC 
# MAGIC Databricks tables (and Parquet files in general) suffer from the "Small File Problem". Over time, as streaming jobs or batch processes write small chunks of data to a table, you accumulate millions of tiny `.parquet` files.
# MAGIC 
# MAGIC Spark is designed to read a smaller number of large files efficiently, not a huge number of tiny files.
# MAGIC 
# MAGIC ### The "SQL Server" Translation
# MAGIC *   **OPTIMIZE** is like index rebuilding/defragmentation. It compacts many small files into fewer, larger files (aiming for ~1GB each by default).
# MAGIC *   **VACUUM** is like cleaning up the old transaction log or removing tombstoned records. When you delete a row or run `OPTIMIZE`, the old files are kept around (to support Time Travel). `VACUUM` permanently deletes files older than a retention threshold to save storage costs.

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
import uuid
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

base_path = "/tmp/training/delta_module/"
table_path = base_path + "small_files"

dbutils.fs.rm(table_path, True)

schema = StructType([StructField("id", IntegerType(), False), StructField("data", StringType(), True)])

# Create a scenario where 20 very small appends are performed.
# In a real cluster, this would create at least 20 small files.
for i in range(20):
    df = spark.createDataFrame([(i, str(uuid.uuid4()))], schema)
    df.write.format("delta").mode("append").save(table_path)

print("✅ Setup complete. Table with many small files created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Compacting files with OPTIMIZE
# MAGIC 
# MAGIC Before we run the command, let's look at how many individual files make up this very small table.

# COMMAND ----------

# Count the number of Parquet files before OPTIMIZE
files_before = [f for f in dbutils.fs.ls(table_path) if f.name.endswith(".parquet")]
print(f"Number of Parquet files BEFORE optimization: {len(files_before)}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Your Turn:** Write a SQL statement to `OPTIMIZE` the table. Databricks will read all those small files and rewrite them into a single file.

# COMMAND ----------

# TODO: Run the OPTIMIZE command

# MAGIC %sql
# MAGIC -- --- YOUR CODE HERE ---
# MAGIC -- OPTIMIZE delta.`path`

# COMMAND ----------

# MAGIC %md
# MAGIC Let's check the number of active Parquet files again. Notice the difference!

# COMMAND ----------

# Count the number of Parquet files after OPTIMIZE
# We use dbutils to look directly at the storage
files_after = [f for f in dbutils.fs.ls(table_path) if f.name.endswith(".parquet")]
print(f"Number of Parquet files AFTER optimization: {len(files_after)}")

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    history = spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`").collect()
    operation_types = [row['operation'] for row in history]
    
    assert "OPTIMIZE" in operation_types, "OPTIMIZE command was not found in the table history."
    
    print("✅ SUCCESS! You have compacted the small files.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 2: Cleaning up with VACUUM
# MAGIC 
# MAGIC You might notice that even though `OPTIMIZE` ran, the old small Parquet files are still sitting in your storage bucket! This is because Delta Lake keeps them around in case you want to Time Travel back to a state before the optimization.
# MAGIC 
# MAGIC However, keeping every single old file forever will skyrocket your Azure storage bill. We use `VACUUM` to delete old files that are no longer referenced by the active transaction log and are older than a retention threshold.

# COMMAND ----------

# MAGIC %md
# MAGIC **Your Turn:** Write a SQL statement to `VACUUM` the table.
# MAGIC 
# MAGIC *Note: By default, Databricks prevents you from vacuuming files newer than 7 days (168 hours) to prevent accidentally breaking running queries. Because we just created this table 5 minutes ago, we have to disable that safety check for this exercise.*

# COMMAND ----------

# Disable the retention duration safety check (DO NOT do this in production normally!)
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# COMMAND ----------

# TODO: Run the VACUUM command

# MAGIC %sql
# MAGIC -- We want to vacuum files older than 0 hours (i.e., immediately delete anything not in the current active version)
# MAGIC -- Hint: VACUUM delta.`path` RETAIN 0 HOURS
# MAGIC 
# MAGIC -- --- YOUR CODE HERE ---

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    # Check if vacuum was run
    history = spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`").collect()
    operation_types = [row['operation'] for row in history]
    
    assert "VACUUM START" in operation_types or "VACUUM END" in operation_types, "VACUUM command was not found in the table history."
    
    # Check the physical files on disk
    final_files = [f for f in dbutils.fs.ls(table_path) if f.name.endswith(".parquet")]
    assert len(final_files) == 1, f"There should only be 1 active Parquet file left, but found {len(final_files)}. Did you RETAIN 0 HOURS?"
    
    print("✅ SUCCESS! You have successfully vacuumed the old files.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")
except Exception as e:
     print(f"❌ FAILED: An unexpected error occurred: {e}")
