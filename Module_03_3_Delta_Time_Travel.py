# Databricks notebook source
# MAGIC %md
# MAGIC # Module 3.3: Time Travel & Schema Evolution
# MAGIC 
# MAGIC Because Delta Lake keeps a transaction log of every change (inserts, updates, deletes), it natively supports "Time Travel." 
# MAGIC 
# MAGIC ### The "SQL Server" Translation
# MAGIC Time Travel in Delta Lake is conceptually very similar to **System-Versioned Temporal Tables** in SQL Server. However, in SQL Server, you have to explicitly create a history table and set up the temporal link. In Delta Lake, it happens automatically out-of-the-box simply by querying older versions of the `_delta_log`.
# MAGIC 
# MAGIC Additionally, we'll look at **Schema Evolution**. Unlike strict RDBMS tables, Delta allows you to dynamically add new columns during a write operation.

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

base_path = "/tmp/training/delta_module/"
table_path = base_path + "inventory"

# Clean up any previous runs
dbutils.fs.rm(table_path, True)

# Create Version 0
schema = StructType([
    StructField("ProductID", IntegerType(), False),
    StructField("ProductName", StringType(), True),
    StructField("Quantity", IntegerType(), True)
])

data_v0 = [(1, "Laptop", 50), (2, "Mouse", 200)]
df_v0 = spark.createDataFrame(data_v0, schema)
df_v0.write.format("delta").mode("overwrite").save(table_path)

# Create Version 1 (Accidental Delete)
spark.read.format("delta").load(table_path).createOrReplaceTempView("inventory")
spark.sql("DELETE FROM inventory WHERE ProductID = 1")

print("Current State of Inventory Table:")
display(spark.sql("SELECT * FROM inventory"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Time Travel to Rescue Data
# MAGIC 
# MAGIC Oh no! Someone accidentally deleted the "Laptop" inventory (Version 1). We need to get it back.
# MAGIC 
# MAGIC You can view the history of a Delta table using `DESCRIBE HISTORY`.

# COMMAND ----------

# Run this to see the transaction log history
display(spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Your Turn:** Query the table as it existed at `VERSION AS OF 0`.
# MAGIC 
# MAGIC *Hint: In Spark SQL, you append `VERSION AS OF <version_number>` to your table name/path.*

# COMMAND ----------

# TODO: Write a SQL query to select all records from version 0

# MAGIC %sql
# MAGIC -- --- YOUR CODE HERE ---
# MAGIC -- SELECT * FROM ...

# COMMAND ----------

# MAGIC %md
# MAGIC Once you've verified the data is in Version 0, we can restore the table.
# MAGIC Databricks provides a handy `RESTORE` command.

# COMMAND ----------

# TODO: Restore the table to Version 0

# MAGIC %sql
# MAGIC -- Hint: RESTORE TABLE delta.`path` TO VERSION AS OF 0
# MAGIC -- --- YOUR CODE HERE ---

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    df_check = spark.read.format("delta").load(table_path)
    assert df_check.count() == 2, "Table was not restored. Row count should be 2."
    
    laptop_qty = df_check.filter("ProductID = 1").select("Quantity").collect()[0][0]
    assert laptop_qty == 50, "Laptop inventory missing or incorrect."
    
    print("✅ SUCCESS! You successfully time-traveled and restored the table.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 2: Schema Evolution
# MAGIC 
# MAGIC Business requirements change. Now we need to track the `Supplier` for our inventory, a column that doesn't exist in our current table schema.
# MAGIC 
# MAGIC In SQL Server, you would run an `ALTER TABLE ADD COLUMN`. 
# MAGIC In Delta, we can simply append a DataFrame with the new column and tell Delta to merge the schema dynamically.

# COMMAND ----------

# Setup new data with an extra column
new_data = [(3, "Keyboard", 150, "TechSupplies Inc.")]
new_schema = StructType([
    StructField("ProductID", IntegerType(), False),
    StructField("ProductName", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("Supplier", StringType(), True) # NEW COLUMN
])

df_new = spark.createDataFrame(new_data, new_schema)
display(df_new)

# COMMAND ----------

# MAGIC %md
# MAGIC **Your Turn:** Append `df_new` to our existing Delta table.
# MAGIC 
# MAGIC If you just try `df_new.write.format("delta").mode("append").save(table_path)`, it will fail because the schemas don't match.
# MAGIC 
# MAGIC *Hint: Add `.option("mergeSchema", "true")` to your write command.*

# COMMAND ----------

# TODO: Append the new data and evolve the schema

# Uncomment and complete the code below:
# df_new.write.format("delta") 
#       # --- YOUR CODE HERE ---
#       .save(table_path)

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    df_final = spark.read.format("delta").load(table_path)
    
    assert "Supplier" in df_final.columns, "Supplier column was not added. Did you use mergeSchema?"
    assert df_final.count() == 3, "Row count is incorrect. Expected 3 rows."
    
    print("✅ SUCCESS! Schema evolved successfully.")
    display(df_final)
except AssertionError as e:
    print(f"❌ FAILED: {e}")
