# Databricks notebook source
display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

CATALOG = "workspace"

# One schema per layer of the pipeline
for schema in ["landing", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

# A Volume is a folder inside Unity Catalog where we can upload files
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.raw_files")

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/landing/raw_files/"))