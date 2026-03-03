# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2: PySpark Fundamentals for the SQL Developer
# MAGIC 
# MAGIC Welcome to PySpark! As an experienced MS SQL/T-SQL developer, you already know how to manipulate data. This module translates your SQL knowledge into PySpark's DataFrame API.
# MAGIC 
# MAGIC ### Key Concept: Lazy Evaluation
# MAGIC Unlike a T-SQL stored procedure that executes line-by-line, PySpark is **lazy**. 
# MAGIC When you write a transformation (like `filter` or `select`), Spark doesn't process the data immediately. Instead, it builds an execution plan (a DAG). The data is only processed when you call an **Action** (like `display()`, `count()`, or `write`).
# MAGIC 
# MAGIC ### The T-SQL to PySpark Dictionary:
# MAGIC *   `SELECT column` -> `.select("column")`
# MAGIC *   `WHERE column = value` -> `.filter(col("column") == value)`
# MAGIC *   `GROUP BY column` -> `.groupBy("column")`
# MAGIC *   `ORDER BY column DESC` -> `.orderBy(col("column").desc())`

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
# We are creating a mock dataset in memory so you don't need to connect to ADLS just yet.
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import pyspark.sql.functions as F

schema = StructType([
    StructField("EmployeeID", IntegerType(), False),
    StructField("Department", StringType(), True),
    StructField("Region", StringType(), True),
    StructField("SalesAmount", DoubleType(), True)
])

data = [
    (1, "Sales", "North America", 1500.00),
    (2, "Sales", "Europe", 2200.50),
    (3, "IT", "North America", 0.0),
    (4, "Sales", "North America", 3500.00),
    (5, "Marketing", "Europe", 500.00)
]

# spark is the globally available SparkSession in Databricks
df_raw = spark.createDataFrame(data, schema)
display(df_raw) # Action: Forces Spark to execute and render the table

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Basic Filtering and Column Creation
# MAGIC **Scenario:** The business only wants to see Sales department performance in North America, and they want a new column calculating a 10% bonus.
# MAGIC 
# MAGIC In T-SQL, you would write:
# MAGIC ```sql
# MAGIC SELECT EmployeeID, Department, SalesAmount, (SalesAmount * 0.10) as Bonus
# MAGIC FROM RawData
# MAGIC WHERE Department = 'Sales' AND Region = 'North America'
# MAGIC ```
# MAGIC 
# MAGIC **Your Turn:** Translate this into PySpark in the cell below.

# COMMAND ----------

# TODO: Complete the PySpark transformation
# 1. Filter for Department == "Sales" AND Region == "North America"
# 2. Select EmployeeID, Department, SalesAmount
# 3. Add a new column "Bonus" (SalesAmount * 0.10) using .withColumn()

# Uncomment and complete the code below:
# df_sales_na = df_raw.filter(
#     # --- YOUR CODE HERE ---
# )
# display(df_sales_na)

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK (Automated Testing)
# As an engineer, you know the value of unit tests. This verifies your DataFrame logic.

try:
    assert 'df_sales_na' in locals(), "DataFrame 'df_sales_na' not defined. Did you uncomment the code?"
    assert df_sales_na.count() == 2, "Row count is incorrect. Did you filter for both Sales AND North America?"
    assert "Bonus" in df_sales_na.columns, "Missing 'Bonus' column. Did you use .withColumn()?"
    
    # Check if the bonus calculation is correct for Employee 1
    emp1_bonus = df_sales_na.filter(F.col("EmployeeID") == 1).select("Bonus").collect()[0][0]
    assert emp1_bonus == 150.0, "Bonus calculation is incorrect."
    
    print("✅ SUCCESS! Your DataFrame transformations are correct.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")
except Exception as e:
    print(f"❌ FAILED: Your code threw an error: {e}. Check your syntax.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 2: Aggregations (The `GROUP BY`)
# MAGIC **Scenario:** Generate a summary report showing the Total Sales and Average Sales per Department.
# MAGIC 
# MAGIC **Your Turn:** Use `.groupBy()` and `.agg()` to calculate total (`sum`) and average (`avg`) sales.
# MAGIC *Hint: You will need to use `F.sum()` and `F.avg()` from the `pyspark.sql.functions` library we imported during setup.*

# COMMAND ----------

# TODO: Group by Department and aggregate

# Uncomment and complete the code below:
# df_summary = df_raw.groupBy("Department").agg(
#     # --- YOUR CODE HERE ---
# )
# display(df_summary)
