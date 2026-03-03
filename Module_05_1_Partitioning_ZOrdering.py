# Databricks notebook source
# MAGIC %md
# MAGIC # Module 5.1: Partitioning vs. Z-Ordering
# MAGIC 
# MAGIC As your data volumes grow, scanning every Parquet file in your Data Lake becomes inefficient. Databricks provides two primary mechanisms to structure data on disk for faster queries: **Partitioning** and **Z-Ordering**.
# MAGIC 
# MAGIC ### The "SQL Server" Translation
# MAGIC *   **Partitioning** is similar to SQL Server Table Partitioning (splitting data into separate file groups based on a column, usually a date). It physically separates data into different folders (e.g., `year=2023/month=01/`).
# MAGIC *   **Z-Ordering** is a technique that co-locates related information in the same set of files. Think of it conceptually like a **Clustered Index**, sorting the data logically within files based on multiple columns to allow Spark to skip irrelevant files during queries.

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
from pyspark.sql.functions import rand, randn, date_add, to_date, lit
from pyspark.sql.types import IntegerType
import pyspark.sql.functions as F
import datetime

base_path = "/tmp/training/delta_module/"

# Create a large simulated dataset (1M rows)
df_large = spark.range(1000000).withColumn("customer_id", (rand() * 10000).cast(IntegerType())) 
                               .withColumn("order_date", date_add(lit(datetime.date(2023, 1, 1)), (rand() * 365).cast(IntegerType()))) 
                               .withColumn("amount", randn() * 100 + 500)

df_large.createOrReplaceTempView("simulated_orders")
print("✅ Setup complete. Large dummy dataset generated.")
display(df_large.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Exploring Partitioning
# MAGIC 
# MAGIC **Rule of Thumb:** Only partition tables that are very large (TB scale) and on columns with low cardinality (like `year` or `month`). If you partition on a high-cardinality column like `customer_id`, you will create millions of tiny folders, which will drastically slow down your queries (the "Small File Problem").
# MAGIC 
# MAGIC Let's write our simulated dataset partitioned by `order_date` (which is highly granular, but serves as a good example of how folders are created).

# COMMAND ----------

# TODO: Write a DataFrame partitioned by a column

# Uncomment and complete the code to partition by `order_date`:
# partitioned_path = base_path + "orders_partitioned"
# df_large.write.format("delta").mode("overwrite") 
#         # --- YOUR CODE HERE ---
#         .save(partitioned_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's inspect the underlying folder structure. You should see a folder for every unique `order_date`.

# COMMAND ----------

# Inspect the partitioned directory
print("--- Partitioned Directory Structure ---")
# display(dbutils.fs.ls(partitioned_path)[:10]) # Show the first 10 folders

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 2: Using Z-Ordering
# MAGIC 
# MAGIC If you frequently query by high-cardinality columns (like `customer_id` or `product_id`), **Z-Ordering** is the answer. It rearranges the data within existing files (or partitions) to map multidimensional data into a single dimension.
# MAGIC 
# MAGIC First, we write the data *without* partitioning (just raw files).

# COMMAND ----------

# Write unpartitioned data
zorder_path = base_path + "orders_zordered"
df_large.write.format("delta").mode("overwrite").save(zorder_path)

print(f"Data saved to {zorder_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC Now, we run the `OPTIMIZE` command and tell Delta to Z-Order by `customer_id`. Databricks will rewrite the Parquet files to group similar customer IDs together.

# COMMAND ----------

# TODO: Run the OPTIMIZE command with Z-Ordering

# MAGIC %sql
# MAGIC -- We use Spark SQL to run OPTIMIZE on the path
# MAGIC -- OPTIMIZE delta.`path` ZORDER BY (column_name)
# MAGIC 
# MAGIC -- --- YOUR CODE HERE ---

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    # Check if optimize was run by looking at the transaction log history
    history = spark.sql(f"DESCRIBE HISTORY delta.`{zorder_path}`").collect()
    operation_types = [row['operation'] for row in history]
    
    assert "OPTIMIZE" in operation_types, "OPTIMIZE command was not found in the table history."
    
    print("✅ SUCCESS! You have successfully Z-Ordered the Delta table.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")
except Exception as e:
     print(f"❌ FAILED: An unexpected error occurred: {e}")
