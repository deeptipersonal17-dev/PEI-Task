# Databricks notebook source
RAW_PATH = "/Volumes/workspace/landing/raw_files"

products_df = (
    spark.read
    .option("header", "true")      # first line holds the column names
    .option("inferSchema", "false")  # keep every value as text in the raw layer
    .option("quote", '"')          # product names contain commas inside "quotes"
    .option("escape", '"')
    .csv(f"{RAW_PATH}/Products.csv")
)

print("rows:", products_df.count())
products_df.printSchema()
display(products_df.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F
import re

def to_snake_case(name):
    """'Sub-Category' -> 'sub_category', 'Price per product' -> 'price_per_product'"""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()

def prepare_raw(df):
    """Rename columns to snake_case and add two audit columns."""
    df = df.toDF(*[to_snake_case(c) for c in df.columns])
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))  # which file the row came from
          .withColumn("_ingested_at", F.current_timestamp())         # when we loaded it
    )

products_raw = prepare_raw(products_df)

(products_raw.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.bronze.products_raw"))

display(spark.table("workspace.bronze.products_raw").limit(5))

# COMMAND ----------

orders_df = (
    spark.read
    .option("multiLine", "true")           # the file is one big JSON array, not one object per line
    .option("primitivesAsString", "true")  # read numbers as text too (raw layer = data as it arrived)
    .json(f"{RAW_PATH}/Orders.json")
)

print("rows:", orders_df.count())
orders_df.printSchema()

orders_raw = prepare_raw(orders_df)

(orders_raw.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.bronze.orders_raw"))

display(spark.table("workspace.bronze.orders_raw").limit(5))

# COMMAND ----------

# MAGIC %pip install openpyxl --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import re
import pandas as pd
from pyspark.sql import functions as F

RAW_PATH = "/Volumes/workspace/landing/raw_files"
excel_file = f"{RAW_PATH}/Customer.xlsx"

def to_snake_case(name):
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()

# dtype=str keeps every value as text; keep_default_na=False stops pandas
# turning empty cells into the text "nan"
pdf = pd.read_excel(excel_file, sheet_name=0, dtype=str,
                    keep_default_na=False, engine="openpyxl")
print("rows:", len(pdf))

customers_df = spark.createDataFrame(pdf)
customers_df = customers_df.toDF(*[to_snake_case(c) for c in customers_df.columns])

customers_raw = (
    customers_df
    .withColumn("_source_file", F.lit(excel_file))   # pandas has no _metadata, so we set the path ourselves
    .withColumn("_ingested_at", F.current_timestamp())
)

(customers_raw.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.bronze.customers_raw"))

display(spark.table("workspace.bronze.customers_raw").limit(10))