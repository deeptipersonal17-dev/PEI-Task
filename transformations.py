"""Business rules for the e-commerce pipeline (Tasks 2-4).

Pure functions: DataFrame in, DataFrame (or Column) out. Nothing here reads or
writes tables, so every rule can be unit-tested with tiny in-memory DataFrames.
Notebooks 02-04 import these functions; tests/ test exactly the same code.
"""
from pyspark.sql import functions as F, Window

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

def parse_date(c):
    """Day-first dates ('21/8/2016'). Impossible dates ('31/2/2018') become NULL instead of failing."""
    return F.to_date(F.try_to_timestamp(F.trim(c), F.lit("d/M/yyyy")))

def dedupe_products(products):
    """One row per product_id (alphabetically first name, then state) + how many source rows it had."""
    w = Window.partitionBy("product_id").orderBy(F.col("product_name").asc_nulls_last(),
                                                 F.col("state").asc_nulls_last())
    return (
        products
        .withColumn("source_row_count", F.count(F.lit(1)).over(Window.partitionBy("product_id")))
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .drop("rn")
    )

def enrich_orders(orders, customers, products):
    """LEFT-join customer and product details onto order lines; missing ones become 'Unknown'."""
    c = customers.select("customer_id", "customer_name", "country")
    p = products.select("product_id", "category", "sub_category")
    return (
        orders
        .join(F.broadcast(c), "customer_id", "left")
        .join(F.broadcast(p), "product_id", "left")
        .withColumn("is_customer_found", F.col("country").isNotNull())
        .withColumn("is_product_found", F.col("category").isNotNull())
        .withColumn("customer_name", F.coalesce("customer_name", F.lit("Unknown")))
        .withColumn("country", F.coalesce("country", F.lit("Unknown")))
        .withColumn("category", F.coalesce("category", F.lit("Unknown")))
        .withColumn("sub_category", F.coalesce("sub_category", F.lit("Unknown")))
    )

def profit_aggregate(orders_enriched):
    """Profit by year x category x sub-category x customer."""
    return (
        orders_enriched.groupBy(F.col("order_year").alias("year"), "category", "sub_category",
                                "customer_id", "customer_name")
        .agg(
            F.sum("profit").cast("decimal(18,2)").alias("total_profit"),
            F.sum("sales_amount").cast("decimal(18,2)").alias("total_sales"),
            F.sum("quantity").alias("total_quantity"),
            F.countDistinct("order_id").alias("order_count"),
        )
    )

# ---------- table-level transformations (used by notebooks 02-04 and by the tests) ----------

def clean_customers(raw):
    """Task 2: typed, cleaned customers, exactly one row per customer_id."""
    email = F.lower(blank_to_null(F.col("email")))
    postal = F.regexp_replace(blank_to_null(F.col("postal_code")), r"\.0+$", "")
    return (
        raw.select(
            F.upper(blank_to_null(F.col("customer_id"))).alias("customer_id"),
            clean_name(F.col("customer_name")).alias("customer_name"),
            F.col("customer_name").alias("customer_name_raw"),
            F.when(email.rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"), email).alias("email"),
            clean_phone(F.col("phone")).alias("phone"),
            F.regexp_replace(blank_to_null(F.col("address")), r"\s*\n\s*", ", ").alias("address"),
            blank_to_null(F.col("segment")).alias("segment"),
            blank_to_null(F.col("country")).alias("country"),
            blank_to_null(F.col("city")).alias("city"),
            blank_to_null(F.col("state")).alias("state"),
            F.when(postal.rlike(r"^\d{3,5}$"), F.lpad(postal, 5, "0")).alias("postal_code"),
            blank_to_null(F.col("region")).alias("region"),
        )
        .filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )

def clean_products(raw):
    """Task 2: typed products, exactly one row per product_id."""
    typed = raw.select(
        F.upper(blank_to_null(F.col("product_id"))).alias("product_id"),
        blank_to_null(F.col("category")).alias("category"),
        blank_to_null(F.col("sub_category")).alias("sub_category"),
        blank_to_null(F.col("product_name")).alias("product_name"),
        blank_to_null(F.col("state")).alias("state"),
        F.expr("try_cast(trim(price_per_product) AS decimal(12,4))").alias("price_per_product"),
    ).filter(F.col("product_id").isNotNull())
    return dedupe_products(typed)

def clean_orders(raw):
    """Task 3: typed order lines; profit rounded half-up to 2 decimals."""
    return raw.select(
        F.expr("try_cast(row_id AS int)").alias("row_id"),
        F.upper(blank_to_null(F.col("order_id"))).alias("order_id"),
        parse_date(F.col("order_date")).alias("order_date"),
        parse_date(F.col("ship_date")).alias("ship_date"),
        blank_to_null(F.col("ship_mode")).alias("ship_mode"),
        F.upper(blank_to_null(F.col("customer_id"))).alias("customer_id"),
        F.upper(blank_to_null(F.col("product_id"))).alias("product_id"),
        F.expr("try_cast(quantity AS int)").alias("quantity"),
        F.expr("try_cast(price AS decimal(14,2))").alias("sales_amount"),
        F.expr("try_cast(discount AS decimal(5,4))").alias("discount"),
        F.round(F.expr("try_cast(profit AS decimal(14,4))"), 2).cast("decimal(14,2)").alias("profit"),
    ).withColumn("order_year", F.year("order_date"))

def split_valid_orders(orders):
    """Return (valid, quarantine). Valid rows have every required field; one row per row_id."""
    is_valid = (
        F.col("row_id").isNotNull() & F.col("order_id").isNotNull() & F.col("order_date").isNotNull()
        & F.col("customer_id").isNotNull() & F.col("product_id").isNotNull()
        & (F.col("quantity") > 0) & F.col("sales_amount").isNotNull() & F.col("profit").isNotNull()
    )
    valid = orders.filter(is_valid).dropDuplicates(["row_id"])
    quarantine = orders.filter(~is_valid | is_valid.isNull())
    return valid, quarantine
