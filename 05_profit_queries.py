# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT year, ROUND(SUM(total_profit), 2) AS total_profit
# MAGIC FROM workspace.gold.profit_aggregate
# MAGIC GROUP BY year
# MAGIC ORDER BY year;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year, category, ROUND(SUM(total_profit), 2) AS total_profit
# MAGIC FROM workspace.gold.profit_aggregate
# MAGIC GROUP BY year, category
# MAGIC ORDER BY year, category;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, customer_name, ROUND(SUM(total_profit), 2) AS total_profit
# MAGIC FROM workspace.gold.profit_aggregate
# MAGIC GROUP BY customer_id, customer_name
# MAGIC ORDER BY total_profit DESC, customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, customer_name, year, ROUND(SUM(total_profit), 2) AS total_profit
# MAGIC FROM workspace.gold.profit_aggregate
# MAGIC GROUP BY customer_id, customer_name, year
# MAGIC ORDER BY customer_id, year;