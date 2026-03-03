# Azure Databricks for the Microsoft Developer - Training Plan

This repository contains an interactive, code-first training program designed specifically for experienced Microsoft developers (SQL Server, SSIS, C#) who need to learn Azure Databricks (PySpark, Delta Lake).

The course is built using the **"Executable Textbook"** methodology. The curriculum, explanations, and exercises are entirely contained within Databricks Notebooks.

## Course Structure

*   **Module 1:** Architecture and Setup (`Module_01_Architecture_and_Setup.py`)
*   **Module 2:** PySpark Fundamentals (`Module_02_PySpark_Fundamentals.py`)
*   **Module 3:** Delta Lake
    *   3.1 The Transaction Log (`Module_03_1_Delta_Transaction_Log.py`)
    *   3.2 DML Operations (`Module_03_2_Delta_DML.py`)
    *   3.3 Time Travel (`Module_03_3_Delta_Time_Travel.py`)
*   **Module 4:** Orchestration (`Module_04_1_Widgets_Parameterization.py`)
*   **Module 5:** Performance Tuning
    *   5.1 Partitioning & Z-Ordering (`Module_05_1_Partitioning_ZOrdering.py`)
    *   5.2 Optimize & Vacuum (`Module_05_2_Optimize_Vacuum.py`)
*   **Module 6:** Capstone Project
    *   Instructions (`Module_06_1_Capstone_Instructions.py`)
    *   Validator (`Module_06_2_Capstone_Validator.py`)

---

## Instructions for the Instructor

1.  **Repository Setup:** Push all the `.py` files in this directory to an Azure DevOps or GitHub repository.
2.  **Environment Provisioning:** Ensure the student has access to an Azure Databricks Workspace.
3.  **Delivery:** Provide the student with the link to the Git repository. Do not send them PDFs or slide decks.

## Instructions for the Student

1.  **Clone the Repo:**
    *   Log in to your Azure Databricks Workspace.
    *   Navigate to **Workspace** -> **Repos**.
    *   Click **Add Repo** and paste the URL of this Git repository.
    *   Databricks will automatically pull in the `.py` files and render them as interactive notebooks.
2.  **Start the Course:**
    *   Attach your notebook to an active Databricks cluster.
    *   Open `Module_01_Architecture_and_Setup.py` and read the Markdown cells.
    *   Run the Python cells sequentially (`Shift + Enter`).
    *   When you encounter a `# TODO` cell, write the required code to complete the exercise.
    *   Run the provided `assert` cells immediately below your exercise to automatically validate your work.
3.  **The Capstone:**
    *   Module 6 is your final test. You will build an end-to-end Medallion pipeline. Run the validator script when you think you are finished to prove your pipeline works.
