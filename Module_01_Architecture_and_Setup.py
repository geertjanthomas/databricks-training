# Databricks notebook source
# MAGIC %md
# MAGIC # Module 1: Architecture and Setup
# MAGIC 
# MAGIC Welcome to Databricks! As a Microsoft professional, you are used to services like SQL Server, SSIS, and Azure Synapse. Azure Databricks is a managed Apache Spark environment tightly integrated with Azure.
# MAGIC 
# MAGIC ### Key Architectural Concepts:
# MAGIC 1.  **Control Plane vs. Data Plane:**
# MAGIC     *   **Control Plane:** Managed by Microsoft/Databricks. This is where the web UI, notebooks, and job scheduling live.
# MAGIC     *   **Data Plane:** Lives in *your* Azure Subscription. This is where the actual VMs (Clusters) process your data. Your data never leaves your Azure subscription.
# MAGIC 2.  **Storage Integration:**
# MAGIC     *   Databricks does not store your data. Your data lives in **Azure Data Lake Storage (ADLS) Gen2**. 
# MAGIC     *   We securely access ADLS using Azure AD (Service Principals) or Shared Access Signatures, often storing the credentials in **Azure Key Vault**.
# MAGIC 3.  **Compute (Clusters):**
# MAGIC     *   Unlike a static SQL Server VM, Databricks clusters are ephemeral. You spin them up to run code, and they auto-terminate when idle to save money.
# MAGIC 
# MAGIC ---
# MAGIC ### Exercise 1: Exploring the Environment
# MAGIC 
# MAGIC In Databricks, `dbutils` (Databricks Utilities) is a built-in library that lets you interact with the environment, file system, and secrets.

# COMMAND ----------

# 1. Let's look at the Databricks File System (DBFS) root.
# DBFS is an abstraction layer on top of cloud storage.
display(dbutils.fs.ls("/"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Secure Configuration (The "Azure Key Vault" Link)
# MAGIC 
# MAGIC In a real environment, you would never hardcode passwords. You link an Azure Key Vault to Databricks using a "Secret Scope".
# MAGIC 
# MAGIC *Note: Since this is a sandbox, we will simulate reading a secret. If you have linked a Key Vault, you would use:*
# MAGIC `secret_value = dbutils.secrets.get(scope="my_akv_scope", key="storage_account_key")`

# COMMAND ----------

# Simulate fetching a configuration value safely
try:
    # Attempt to read a mock secret
    # This will fail unless you have actually set up a secret scope named 'training'
    my_secret = dbutils.secrets.get(scope="training", key="dummy_key")
    print("Secret retrieved successfully!")
except Exception as e:
    print("Expected error in sandbox environment. In production, this would retrieve your Key Vault secret.")
    print(f"Error details: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Next Steps
# MAGIC 
# MAGIC Now that you know how to execute cells and interact with `dbutils`, proceed to **Module 2: PySpark Fundamentals** to start processing data.
