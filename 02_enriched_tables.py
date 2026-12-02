# Databricks notebook source
from pyspark.sql import functions as F

def blank_to_null(c):
    """Trim spaces; treat '' and spreadsheet errors like '#ERROR!' as missing (NULL)."""
    t = F.trim(c)
    return F.when((t == "") | t.isin("#ERROR!", "#N/A", "#VALUE!", "nan"), None).otherwise(t)

def clean_name(c):
    """Repair corrupted names, e.g. 'Gary567 Hansen' -> 'Gary Hansen', 'Bi1l' -> 'Bill'."""
    v = blank_to_null(c)
    # 1. look-alike characters inside words: Ji11 -> Jill, Bi1l -> Bill, N0ra -> Nora,
    #    Wa55erman -> Wasserman, 5chnelling -> Schnelling, Dan!els -> Daniels, C@thy -> Cathy
    v = F.regexp_replace(v, r"(?<=\p{L})11(?!\d)", "ll")
    v = F.regexp_replace(v, r"(?<=\p{L})1(?=\p{L})", "l")
    v = F.regexp_replace(v, r"(?<=\p{L})0(?=\p{L})", "o")
    v = F.regexp_replace(v, r"(?<=\p{L})55(?=\p{L})", "ss")
    v = F.regexp_replace(v, r"(?<=\p{L})5(?=\p{L})", "s")
    v = F.regexp_replace(v, r"\b5(?=\p{Ll})", "S")
    v = F.regexp_replace(v, r"(?<=\p{L})!(?=\p{L})", "i")
    v = F.regexp_replace(v, r"(?<=\p{L})@(?=\p{L})", "a")
    # 2. re-join a word split by junk: 'Tho   12 =-.mas' -> 'Thomas'
    v = F.regexp_replace(v, r"(?<=\p{L})(?:(?:\s*[^\p{L}\s]+)+\s*|\s{2,})(?=\p{Ll})", "")
    # 3. drop anything that is not a letter, space, apostrophe or hyphen
    v = F.regexp_replace(v, r"[^\p{L}\s'\-]", "")
    # 4. keep ' and - only between letters (O'Rourke, Corey-Lock), drop dangling ones
    v = F.regexp_replace(v, r"(?<=^|[^\p{L}])['\-]|['\-](?=[^\p{L}]|$)", "")
    # 5. collapse extra spaces
    v = F.trim(F.regexp_replace(v, r"\s+", " "))
    return F.when(v == "", None).otherwise(v)

def clean_phone(c):
    """Keep exactly 10 digits, formatted 555-123-4567; anything else -> NULL."""
    v = F.regexp_replace(blank_to_null(c), r"[xX]\s*\d+\s*$", "")  # drop an extension like x5318
    digits = F.regexp_replace(v, r"\D", "")                          # keep digits only
    digits = F.regexp_replace(digits, r"^(001|1)(?=\d{10}$)", "")    # drop the US country code
    return F.when(
        digits.rlike(r"^\d{10}$"),
        F.concat_ws("-", F.substring(digits, 1, 3), F.substring(digits, 4, 3), F.substring(digits, 7, 4)),
    )

# COMMAND ----------

raw = spark.table("workspace.bronze.customers_raw")

email = F.lower(blank_to_null(F.col("email")))
postal = F.regexp_replace(blank_to_null(F.col("postal_code")), r"\.0+$", "")

customers_clean = (
    raw.select(
        F.upper(blank_to_null(F.col("customer_id"))).alias("customer_id"),
        clean_name(F.col("customer_name")).alias("customer_name"),
        F.col("customer_name").alias("customer_name_raw"),  # keep the original for audit
        F.when(email.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"), email).alias("email"),
        clean_phone(F.col("phone")).alias("phone"),
        F.regexp_replace(blank_to_null(F.col("address")), r"\s*\n\s*", ", ").alias("address"),
        blank_to_null(F.col("segment")).alias("segment"),
        blank_to_null(F.col("country")).alias("country"),
        blank_to_null(F.col("city")).alias("city"),
        blank_to_null(F.col("state")).alias("state"),
        F.when(postal.rlike(r"^\d{3,5}$"), F.lpad(postal, 5, "0")).alias("postal_code"),  # 2135 -> 02135
        blank_to_null(F.col("region")).alias("region"),
    )
    .filter(F.col("customer_id").isNotNull())  # a customer without an ID can't be joined to orders
    .dropDuplicates(["customer_id"])           # exactly one row per customer
)

print("customers:", customers_clean.count())
display(
    customers_clean
    .filter("customer_name <> customer_name_raw OR customer_name IS NULL")
    .select("customer_id", "customer_name_raw", "customer_name", "phone", "postal_code")
)

# COMMAND ----------

# 1. Save the cleaned customers (Task 2, part 1)
(customers_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.customers_enriched"))

# 2. Clean the products (Task 2, part 2)
from pyspark.sql import Window

products_typed = spark.table("workspace.bronze.products_raw").select(
    F.upper(blank_to_null(F.col("product_id"))).alias("product_id"),
    blank_to_null(F.col("category")).alias("category"),
    blank_to_null(F.col("sub_category")).alias("sub_category"),
    blank_to_null(F.col("product_name")).alias("product_name"),
    blank_to_null(F.col("state")).alias("state"),
    # try_cast: a bad price like 'abc' becomes NULL instead of failing the job
    F.expr("try_cast(trim(price_per_product) AS decimal(12,4))").alias("price_per_product"),
).filter(F.col("product_id").isNotNull())

# Some product IDs appear on 2 rows. Keep exactly one per ID, always the same one
# (alphabetically first name), and record how many rows the source had.
w = Window.partitionBy("product_id").orderBy(F.col("product_name").asc_nulls_last(),
                                             F.col("state").asc_nulls_last())
products_clean = (
    products_typed
    .withColumn("source_row_count", F.count(F.lit(1)).over(Window.partitionBy("product_id")))
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
)

(products_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.products_enriched"))

print("customers_enriched:", spark.table("workspace.silver.customers_enriched").count())
print("products_raw rows:", products_typed.count())
print("products_enriched:", spark.table("workspace.silver.products_enriched").count())
display(spark.table("workspace.silver.products_enriched").filter("source_row_count > 1").limit(10))