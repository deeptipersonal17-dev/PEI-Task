"""Data-validation tests on the REAL pipeline tables (run after notebooks 01-04).

Unit tests prove the logic on hand-made data; these prove the actual output is
complete and consistent. They are skipped automatically if the tables don't exist.
"""
import os
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

CATALOG = os.environ.get("ECOM_CATALOG", "workspace")


def t(name):
    return f"{CATALOG}.{name}"


@pytest.fixture(scope="module")
def tables(spark):
    names = ["bronze.customers_raw", "bronze.products_raw", "bronze.orders_raw",
             "silver.customers_enriched", "silver.products_enriched", "silver.orders_enriched",
             "gold.profit_aggregate"]
    try:
        missing = [n for n in names if not spark.catalog.tableExists(t(n))]
    except Exception:
        missing = names
    if missing:
        pytest.skip(f"pipeline tables not found: {missing}")
    return {n.split(".")[1]: spark.table(t(n)) for n in names}


def test_raw_tables_have_every_source_row(tables):
    assert tables["customers_raw"].count() == 793
    assert tables["products_raw"].count() == 1851
    assert tables["orders_raw"].count() == 9994


@pytest.mark.parametrize("table, key", [("customers_enriched", "customer_id"),
                                        ("products_enriched", "product_id"),
                                        ("orders_enriched", "row_id")])
def test_enriched_tables_have_unique_non_null_keys(tables, table, key):
    df = tables[table]
    assert df.filter(F.col(key).isNull()).count() == 0
    assert df.count() == df.select(key).distinct().count()


def test_every_raw_order_is_enriched_or_quarantined(spark, tables):
    quarantined = spark.table(t("silver.orders_quarantine")).count() \
        if spark.catalog.tableExists(t("silver.orders_quarantine")) else 0
    assert tables["orders_enriched"].count() + quarantined == tables["orders_raw"].count()


def test_every_order_line_has_customer_and_product_attributes(tables):
    df = tables["orders_enriched"]
    for col in ["customer_name", "country", "category", "sub_category"]:
        assert df.filter(F.col(col).isNull()).count() == 0, f"{col} has NULLs"


def test_orders_with_unknown_product_are_exactly_the_missing_ids(tables):
    unknown = tables["orders_enriched"].filter("NOT is_product_found")
    assert unknown.join(tables["products_enriched"], "product_id", "left_semi").count() == 0


def test_profit_has_two_decimal_places(tables):
    assert dict(tables["orders_enriched"].dtypes)["profit"] == "decimal(14,2)"


def test_profit_reconciles_from_orders_to_aggregate(tables):
    lines = tables["orders_enriched"].agg(F.sum("profit")).first()[0]
    agg = tables["profit_aggregate"].agg(F.sum("total_profit")).first()[0]
    assert lines == agg == Decimal("278417.03")


def test_aggregate_grain_is_unique(tables):
    keys = ["year", "category", "sub_category", "customer_id"]
    agg = tables["profit_aggregate"]
    assert agg.count() == agg.select(*keys).distinct().count()


def test_profit_by_year_matches_expected(tables):
    by_year = {r.year: r.p for r in tables["profit_aggregate"].groupBy("year")
               .agg(F.sum("total_profit").alias("p")).collect()}
    assert by_year == {2014: Decimal("39185.75"), 2015: Decimal("63073.09"),
                       2016: Decimal("65073.23"), 2017: Decimal("111084.96")}
