# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Run All
# MAGIC
# MAGIC Runs every generator notebook end-to-end and writes all six bronze Delta tables to
# MAGIC `dbfs:/demo/university/bronze/`:
# MAGIC
# MAGIC - `students`
# MAGIC - `instructors`
# MAGIC - `classes`
# MAGIC - `admins`
# MAGIC - `registration`
# MAGIC - `registration_issues`
# MAGIC
# MAGIC Each notebook re-derives any upstream tables it needs via `%run`, so this notebook
# MAGIC simply needs to run the "leaf" notebooks (06 transitively runs 05, 03, 02, 01, 00).

# COMMAND ----------

# MAGIC %run ./01_generate_students

# COMMAND ----------

# MAGIC %run ./03_generate_classes

# COMMAND ----------

# MAGIC %run ./04_generate_admins

# COMMAND ----------

# MAGIC %run ./05_generate_registrations

# COMMAND ----------

# MAGIC %run ./06_generate_registration_issues

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify bronze tables

# COMMAND ----------

for table in ["students", "instructors", "classes", "admins", "registration", "registration_issues"]:
    path = bronze_path(table)
    df = spark.read.format("delta").load(path)
    print(f"{table:<22} {df.count():>8,} rows  ->  {path}")
