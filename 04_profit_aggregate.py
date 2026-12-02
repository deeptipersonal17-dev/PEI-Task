# Databricks notebook source
from pyspark.sql import functions as F

orders = spark.table("workspace.silver.orders_enriched")

profit_aggregate = (
    orders.groupBy(
        F.col("order_year").alias("year"),
        "category",
        "sub_category",
        "customer_id",
        "customer_name",
    )
    .agg(
        F.sum("profit").cast("decimal(18,2)").alias("total_profit"),
        F.sum("sales_amount").cast("decimal(18,2)").alias("total_sales"),
        F.sum("quantity").alias("total_quantity"),
        F.countDistinct("order_id").alias("order_count"),
    )
)

(profit_aggregate.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.profit_aggregate"))

agg = spark.table("workspace.gold.profit_aggregate")
lines_total = orders.agg(F.sum("profit")).first()[0]
agg_total = agg.agg(F.sum("total_profit")).first()[0]
print("aggregate rows:      ", agg.count())
print("profit in orders:    ", lines_total)
print("profit in aggregate: ", agg_total)
assert lines_total == agg_total, "profit does not reconcile!"
display(agg.orderBy(F.desc("total_profit")).limit(10))