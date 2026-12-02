# Databricks notebook source
from pyspark.sql import functions as F

def blank_to_null(c):
    """Trim spaces; treat '' and spreadsheet errors like '#ERROR!' as missing (NULL)."""
    t = F.trim(c)
    return F.when((t == "") | t.isin("#ERROR!", "#N/A", "#VALUE!", "nan"), None).otherwise(t)

def parse_date(col_name):
    """Dates are day-first ('21/8/2016'). Impossible dates ('31/2/2018') become NULL instead of failing."""
    return F.expr(f"to_date(try_to_timestamp(trim({col_name}), 'd/M/yyyy'))")

orders_typed = spark.table("workspace.bronze.orders_raw").select(
    F.expr("try_cast(row_id AS int)").alias("row_id"),
    F.upper(blank_to_null(F.col("order_id"))).alias("order_id"),
    parse_date("order_date").alias("order_date"),
    parse_date("ship_date").alias("ship_date"),
    blank_to_null(F.col("ship_mode")).alias("ship_mode"),
    F.upper(blank_to_null(F.col("customer_id"))).alias("customer_id"),
    F.upper(blank_to_null(F.col("product_id"))).alias("product_id"),
    F.expr("try_cast(quantity AS int)").alias("quantity"),
    F.expr("try_cast(price AS decimal(14,2))").alias("sales_amount"),  # Price = line amount (qty x unit price)
    F.expr("try_cast(discount AS decimal(5,4))").alias("discount"),
    # Task 3 requirement: profit rounded to 2 decimal places
    F.round(F.expr("try_cast(profit AS decimal(14,4))"), 2).cast("decimal(14,2)").alias("profit"),
).withColumn("order_year", F.year("order_date"))

# A row is usable only if all of these hold; the rest goes to a quarantine table
is_valid = (
    F.col("row_id").isNotNull() & F.col("order_id").isNotNull() & F.col("order_date").isNotNull()
    & F.col("customer_id").isNotNull() & F.col("product_id").isNotNull()
    & (F.col("quantity") > 0) & F.col("sales_amount").isNotNull() & F.col("profit").isNotNull()
)
orders_valid = orders_typed.filter(is_valid).dropDuplicates(["row_id"])
orders_bad = orders_typed.filter(~is_valid | is_valid.isNull())

print("raw rows:        ", orders_typed.count())
print("valid rows:      ", orders_valid.count())
print("quarantined rows:", orders_bad.count())
print("total profit:    ", orders_valid.agg(F.sum("profit")).first()[0])
display(orders_valid.limit(10))

# COMMAND ----------

customers = spark.table("workspace.silver.customers_enriched").select(
    "customer_id", "customer_name", "country", "segment", "region")
products = spark.table("workspace.silver.products_enriched").select(
    "product_id", "product_name", "category", "sub_category")

orders_enriched = (
    orders_valid
    # LEFT joins keep every order line, even if its customer/product is missing.
    # broadcast() sends the small tables to every worker, so the big orders table is never shuffled.
    .join(F.broadcast(customers), "customer_id", "left")
    .join(F.broadcast(products), "product_id", "left")
    .withColumn("is_customer_found", F.col("country").isNotNull())
    .withColumn("is_product_found", F.col("category").isNotNull())
    .withColumn("customer_name", F.coalesce("customer_name", F.lit("Unknown")))
    .withColumn("country", F.coalesce("country", F.lit("Unknown")))
    .withColumn("category", F.coalesce("category", F.lit("Unknown")))
    .withColumn("sub_category", F.coalesce("sub_category", F.lit("Unknown")))
    .select(
        "row_id", "order_id", "order_date", "order_year", "ship_date", "ship_mode",
        "customer_id", "customer_name", "country", "segment", "region",
        "product_id", "product_name", "category", "sub_category",
        "quantity", "sales_amount", "discount", "profit",
        "is_customer_found", "is_product_found",
    )
)

(orders_enriched.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.orders_enriched"))

# Keep the bad rows for review instead of throwing them away
(orders_bad.withColumn("_quarantined_at", F.current_timestamp())
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.orders_quarantine"))

result = spark.table("workspace.silver.orders_enriched")
print("order lines:  ", result.count())
print("total profit: ", result.agg(F.sum("profit")).first()[0])
display(result.groupBy("is_customer_found", "is_product_found").count())
display(result.select("order_id", "order_date", "customer_name", "country",
                      "category", "sub_category", "quantity", "profit").limit(10))