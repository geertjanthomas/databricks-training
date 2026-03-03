# Databricks notebook source
# MAGIC %md
# MAGIC # Module 4.1: Widgets & Parameterization
# MAGIC 
# MAGIC In an orchestration workflow (like Azure Data Factory running SSIS packages), you often need to pass parameters to your tasks to make them reusable. 
# MAGIC 
# MAGIC ### The "SSIS" Translation
# MAGIC In SSIS, you use Variables and Parameters mapped to a package. In Databricks, we use **Widgets**. 
# MAGIC 
# MAGIC When an external orchestration tool like Azure Data Factory (ADF) or Databricks Workflows calls this notebook, it can pass values into these widgets dynamically.
# MAGIC 
# MAGIC Databricks provides a few types of widgets:
# MAGIC *   `text`: A simple text box.
# MAGIC *   `dropdown`: A single-select list of options.
# MAGIC *   `combobox`: A mix of text and dropdown.
# MAGIC *   `multiselect`: Multiple selections.

# COMMAND ----------

# RUN THIS CELL FIRST: Environment Setup
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("SaleID", IntegerType(), False),
    StructField("Region", StringType(), True),
    StructField("Amount", IntegerType(), True)
])

data = [
    (1, "North America", 100),
    (2, "Europe", 200),
    (3, "Asia", 150),
    (4, "North America", 300)
]

df_sales = spark.createDataFrame(data, schema)
df_sales.createOrReplaceTempView("global_sales")
print("✅ Setup complete. Table 'global_sales' is ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Exercise 1: Creating and Using Widgets
# MAGIC 
# MAGIC Let's say this notebook is designed to run every night to process sales data for a specific region. 
# MAGIC 
# MAGIC We need to create a widget named `target_region` that defaults to "North America".

# COMMAND ----------

# TODO: Create a text widget

# Uncomment and complete the code below:
# dbutils.widgets.text("target_region", "North America", "Select Region")

# Run this cell, and look at the top of your notebook! A UI element should appear.

# COMMAND ----------

# MAGIC %md
# MAGIC Now that the widget exists, we need to read its value into a Python variable, and then use that variable to filter our PySpark DataFrame.

# COMMAND ----------

# TODO: Get the widget value and filter the DataFrame

# 1. Get the value of the widget 'target_region'
# current_region = dbutils.widgets.get("target_region")
# print(f"Processing data for region: {current_region}")

# 2. Filter the df_sales DataFrame using the variable
# df_filtered = df_sales.filter(df_sales.Region == current_region)
# display(df_filtered)

# COMMAND ----------

# RUN THIS CELL TO CHECK YOUR WORK
try:
    assert 'current_region' in locals(), "The variable 'current_region' is not defined."
    assert current_region in ["North America", "Europe", "Asia"], "Invalid region retrieved."
    assert 'df_filtered' in locals(), "The filtered DataFrame 'df_filtered' is not defined."
    
    # We should only have filtered rows
    distinct_regions = [row['Region'] for row in df_filtered.select("Region").distinct().collect()]
    assert len(distinct_regions) == 1 and distinct_regions[0] == current_region, "The DataFrame was not filtered correctly."
    
    print(f"✅ SUCCESS! You successfully read the widget and filtered data for {current_region}.")
except AssertionError as e:
    print(f"❌ FAILED: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Important Clean Up
# MAGIC 
# MAGIC It's good practice to remove widgets when testing locally so they don't litter the top of your notebook forever. 
# MAGIC *(In a production Job, they don't render visually, so it doesn't matter, but it helps during development).*

# COMMAND ----------

# Clean up widgets
dbutils.widgets.removeAll()
print("Widgets removed.")
