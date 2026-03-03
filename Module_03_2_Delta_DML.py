# Databricks notebook source
# MAGIC %md
# MAGIC # Module 3.2: DML Operations (ACID on the Lake)
# MAGIC 
# MAGIC Now that you understand the transaction log, let's explore how Delta Lake brings full Data Manipulation Language (DML) capabilities to a Data Lake environment. 
# MAGIC 
# MAGIC ### Data Warehousing Paradigms
# MAGIC In a traditional SQL Server data warehouse, you frequently handle **Slowly Changing Dimensions (SCDs)** or late-arriving data using the `MERGE` statement (Upsert). 
# MAGIC 
# MAGIC Delta Lake supports standard SQL syntax for these operations:
# MAGIC *   `UPDATE`
# MAGIC *   `DELETE`
# MAGIC *   `MERGE INTO`
# MAGIC 
# MAGIC Under the hood, Delta Lake doesn't modify Parquet files directly. Instead, it writes new Parquet files containing the updated data and adds a new JSON entry to the `_delta_log` indicating that the new files represent the latest state, while marking the old files as "tombstoned" (no longer part of the active table).

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

base_path = "/tmp/training/delta_module/"
table_path = base_path + "dim_customers"

# Clean up any previous runs
dbutils.fs.rm(table_path, True)

# Create an initial "Silver" table (Dim Customers)
schema = StructType([
    StructField("CustomerID", IntegerType(), False),
    StructField("Name", StringType(), True),
    StructField("Email", StringType(), True),
    StructField("Status", StringType(), True)
])

initial_data = [
    (1, "Alice Smith", "alice@test.com", "Active"),
    (2, "Bob Jones", "bob@test.com", "Active"),
    (3, "Charlie Davis", "charlie@old.com", "Inactive")
]

df_initial = spark.createDataFrame(initial_data, schema)
df_initial.write.format("delta").mode("overwrite").save(table_path)

# Register the path as a temporary view so we can query it easily using SQL
spark.read.format("delta").load(table_path).createOrReplaceTempView("dim_customers")

display(spark.sql("SELECT * FROM dim_customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Standard UPDATE and DELETE
# MAGIC 
# MAGIC Let's say Charlie (ID 3) requested his data be deleted (GDPR requirement), and Bob (ID 2) changed his email address.
# MAGIC 
# MAGIC We can execute standard SQL against our temporary view, but because it's backed by a Delta table, the changes will be persisted to the ADLS Gen2 storage path.
# MAGIC 
# MAGIC **Your Turn:** Execute the requested `UPDATE` and `DELETE` commands.

# COMMAND ----------

# TODO: Execute UPDATE and DELETE using %sql magic commands

# MAGIC %sql
# MAGIC -- 1. UPDATE Bob (CustomerID = 2) to change his email to 'bob.jones@newdomain.com'
# MAGIC -- --- YOUR CODE HERE ---
# MAGIC 
# MAGIC 
# MAGIC -- 2. DELETE Charlie (CustomerID = 3) from the table
# MAGIC -- --- YOUR CODE HERE ---

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    df_check = spark.read.format("delta").load(table_path)
    
    # Check Charlie is deleted
    assert df_check.filter("CustomerID = 3").count() == 0, "Charlie (ID 3) was not deleted."
    
    # Check Bob's email is updated
    bob_email = df_check.filter("CustomerID = 2").select("Email").collect()[0][0]
    assert bob_email == 'bob.jones@newdomain.com', f"Bob's email was not updated correctly. Found: {bob_email}"
    
    print("✅ SUCCESS! UPDATE and DELETE operations were successful.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 2: The MERGE Command (Upsert)
# MAGIC 
# MAGIC Now, imagine a nightly batch job drops a new file containing "today's customer updates". Some are brand new customers (INSERT), and some are updates to existing customers (UPDATE).
# MAGIC 
# MAGIC Let's set up the new incoming data (our source).

# COMMAND ----------

# Setup incoming data
incoming_data = [
    (1, "Alice Smith", "alice.smith@test.com", "Active"), # UPDATE: Email changed
    (4, "David Clark", "david@test.com", "Active")        # INSERT: New Customer
]
df_incoming = spark.createDataFrame(incoming_data, schema)
df_incoming.createOrReplaceTempView("incoming_customers")

print("Incoming updates:")
display(spark.sql("SELECT * FROM incoming_customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Your Turn:** Write a `MERGE INTO` statement to Upsert `incoming_customers` into `dim_customers`.
# MAGIC 
# MAGIC Match on `CustomerID`.
# MAGIC *   When matched, update all columns.
# MAGIC *   When not matched, insert all columns.

# COMMAND ----------

# TODO: Write the MERGE statement

# MAGIC %sql
# MAGIC -- Hint: The syntax is almost identical to T-SQL MERGE
# MAGIC -- MERGE INTO target_table t USING source_table s ON t.id = s.id
# MAGIC -- WHEN MATCHED THEN UPDATE SET *
# MAGIC -- WHEN NOT MATCHED THEN INSERT *
# MAGIC 
# MAGIC -- --- YOUR CODE HERE ---

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    df_final = spark.read.format("delta").load(table_path)
    
    # Check David was inserted
    assert df_final.filter("CustomerID = 4").count() == 1, "David (ID 4) was not inserted."
    
    # Check Alice's email was updated
    alice_email = df_final.filter("CustomerID = 1").select("Email").collect()[0][0]
    assert alice_email == 'alice.smith@test.com', f"Alice's email was not updated. Found: {alice_email}"
    
    print("✅ SUCCESS! MERGE operation was successful.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")
