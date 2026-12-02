"""Unit tests for Task 3 (clean_orders, split_valid_orders, enrich_orders),
Task 4 (profit_aggregate) and the Task 5 rollups."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from transformations import clean_orders, enrich_orders, profit_aggregate, split_valid_orders

RAW_ORDER_COLS = ("row_id string, order_id string, order_date string, ship_date string, ship_mode string, "
                  "customer_id string, product_id string, quantity string, price string, discount string, "
                  "profit string")


def raw_order(**overrides):
    row = dict(row_id="1", order_id="CA-2016-122581", order_date="21/8/2016", ship_date="25/8/2016",
               ship_mode="Standard Class", customer_id="JK-15370", product_id="FUR-CH-10002961",
               quantity="7", price="573.17", discount="0.3", profit="63.6884")
    row.update(overrides)
    return tuple(row.values())


def cleaned(spark, *rows):
    return clean_orders(spark.createDataFrame(list(rows), RAW_ORDER_COLS))


# ---------------------------------------------------------------- clean_orders
def test_order_is_typed_correctly(spark):
    row = cleaned(spark, raw_order()).first()
    assert row.row_id == 1
    assert row.order_date == date(2016, 8, 21)
    assert row.ship_date == date(2016, 8, 25)
    assert row.order_year == 2016
    assert row.quantity == 7
    assert row.sales_amount == Decimal("573.17")
    assert row.discount == Decimal("0.3000")
    assert row.profit == Decimal("63.69")


def test_ids_are_upper_cased_and_trimmed(spark):
    row = cleaned(spark, raw_order(customer_id=" jk-15370 ", product_id="fur-ch-1", order_id="ca-1")).first()
    assert (row.customer_id, row.product_id, row.order_id) == ("JK-15370", "FUR-CH-1", "CA-1")


@pytest.mark.parametrize("field, bad", [("quantity", "abc"), ("price", "#ERROR!"), ("profit", ""),
                                        ("row_id", "x1"), ("discount", "ten")])
def test_bad_numbers_become_null_without_failing(spark, field, bad):
    col = {"price": "sales_amount"}.get(field, field)
    assert cleaned(spark, raw_order(**{field: bad})).first()[col] is None


# ---------------------------------------------------------------- split_valid_orders
@pytest.mark.parametrize("field, bad", [
    ("row_id", ""), ("order_id", ""), ("order_date", "31/2/2018"), ("customer_id", ""),
    ("product_id", ""), ("quantity", "0"), ("quantity", "-3"), ("price", "abc"), ("profit", "abc"),
])
def test_invalid_rows_go_to_quarantine(spark, field, bad):
    valid, quarantine = split_valid_orders(cleaned(spark, raw_order(**{field: bad})))
    assert (valid.count(), quarantine.count()) == (0, 1)


def test_valid_row_is_not_quarantined(spark):
    valid, quarantine = split_valid_orders(cleaned(spark, raw_order()))
    assert (valid.count(), quarantine.count()) == (1, 0)


def test_missing_ship_date_or_discount_is_allowed(spark):
    valid, _ = split_valid_orders(cleaned(spark, raw_order(ship_date="", discount="")))
    assert valid.count() == 1


def test_negative_profit_is_valid(spark):
    valid, _ = split_valid_orders(cleaned(spark, raw_order(profit="-14.92")))
    assert valid.first().profit == Decimal("-14.92")


def test_duplicate_row_ids_are_kept_once(spark):
    valid, _ = split_valid_orders(cleaned(spark, raw_order(), raw_order()))
    assert valid.count() == 1


def test_no_row_is_lost_between_valid_and_quarantine(spark):
    rows = [raw_order(row_id=str(i)) for i in range(1, 6)] + [raw_order(row_id="9", quantity="0")]
    df = cleaned(spark, *rows)
    valid, quarantine = split_valid_orders(df)
    assert valid.count() + quarantine.count() == df.count() == 6


# ---------------------------------------------------------------- enrich_orders
@pytest.fixture
def dims(spark):
    customers = spark.createDataFrame([("C1", "Ann Lee", "United States"), ("C2", None, "United States")],
                                      "customer_id string, customer_name string, country string")
    products = spark.createDataFrame([("P1", "Furniture", "Chairs"), ("P2", "Technology", "Phones")],
                                     "product_id string, category string, sub_category string")
    return customers, products


@pytest.fixture
def orders(spark):
    return spark.createDataFrame(
        [(1, "O1", "C1", "P1", 2016, 2, Decimal("100.00"), Decimal("10.00")),
         (2, "O1", "C1", "P_MISSING", 2016, 1, Decimal("50.00"), Decimal("-4.50")),
         (3, "O2", "C_MISSING", "P2", 2017, 3, Decimal("30.00"), Decimal("5.25")),
         (4, "O3", "C1", "P1", 2017, 1, Decimal("20.00"), Decimal("1.10")),
         (5, "O4", "C2", "P2", 2017, 1, Decimal("10.00"), Decimal("2.00"))],
        "row_id int, order_id string, customer_id string, product_id string, order_year int, "
        "quantity int, sales_amount decimal(14,2), profit decimal(14,2)")


def test_enrichment_never_loses_or_duplicates_lines(orders, dims):
    out = enrich_orders(orders, *dims)
    assert sorted(r.row_id for r in out.collect()) == [1, 2, 3, 4, 5]


def test_enrichment_adds_customer_name_country_category_subcategory(orders, dims):
    row = enrich_orders(orders, *dims).filter("row_id = 1").first()
    assert (row.customer_name, row.country, row.category, row.sub_category) == \
           ("Ann Lee", "United States", "Furniture", "Chairs")
    assert row.is_customer_found and row.is_product_found


def test_unknown_product_is_labelled_and_flagged(orders, dims):
    row = enrich_orders(orders, *dims).filter("row_id = 2").first()
    assert (row.category, row.sub_category, row.is_product_found) == ("Unknown", "Unknown", False)


def test_unknown_customer_is_labelled_and_flagged(orders, dims):
    row = enrich_orders(orders, *dims).filter("row_id = 3").first()
    assert (row.customer_name, row.country, row.is_customer_found) == ("Unknown", "Unknown", False)


def test_known_customer_with_missing_name_shows_unknown_but_is_found(orders, dims):
    row = enrich_orders(orders, *dims).filter("row_id = 5").first()
    assert (row.customer_name, row.is_customer_found) == ("Unknown", True)


def test_enrichment_keeps_total_profit(orders, dims):
    out = enrich_orders(orders, *dims)
    assert out.agg(F.sum("profit")).first()[0] == orders.agg(F.sum("profit")).first()[0]


def test_duplicate_dimension_rows_would_duplicate_lines(spark, orders, dims):
    """Documents WHY products are de-duplicated before the join."""
    customers, products = dims
    dup_products = products.unionByName(products.filter("product_id = 'P1'"))
    assert enrich_orders(orders, customers, dup_products).count() == 7  # 2 extra lines = double-counted profit


# ---------------------------------------------------------------- profit_aggregate (Task 4)
def test_aggregate_grain_is_year_category_subcategory_customer(orders, dims):
    agg = profit_aggregate(enrich_orders(orders, *dims))
    keys = ["year", "category", "sub_category", "customer_id"]
    assert agg.count() == agg.select(*keys).distinct().count() == 5


def test_aggregate_sums_profit_sales_quantity(spark, dims):
    customers, products = dims
    two_lines = spark.createDataFrame(
        [(1, "O1", "C1", "P1", 2016, 2, Decimal("100.00"), Decimal("10.00")),
         (2, "O2", "C1", "P1", 2016, 3, Decimal("50.00"), Decimal("-4.50"))],
        "row_id int, order_id string, customer_id string, product_id string, order_year int, "
        "quantity int, sales_amount decimal(14,2), profit decimal(14,2)")
    row = profit_aggregate(enrich_orders(two_lines, customers, products)).first()
    assert (row.total_profit, row.total_sales, row.total_quantity, row.order_count) == \
           (Decimal("5.50"), Decimal("150.00"), 5, 2)


def test_aggregate_counts_distinct_orders(orders, dims):
    agg = profit_aggregate(enrich_orders(orders, *dims))
    assert agg.agg(F.sum("order_count")).first()[0] == 5   # O1 appears in two groups (different products)


def test_aggregate_total_profit_reconciles_with_lines(orders, dims):
    agg = profit_aggregate(enrich_orders(orders, *dims))
    assert agg.agg(F.sum("total_profit")).first()[0] == Decimal("13.85")  # 10 - 4.5 + 5.25 + 1.1 + 2


def test_aggregate_of_empty_input_is_empty(spark, orders, dims):
    assert profit_aggregate(enrich_orders(orders.limit(0), *dims)).count() == 0


# ---------------------------------------------------------------- Task 5 rollups
def test_task5_rollups_all_reconcile_to_the_same_total(spark, orders, dims):
    profit_aggregate(enrich_orders(orders, *dims)).createOrReplaceTempView("profit_aggregate_test")
    queries = [
        "SELECT year, SUM(total_profit) AS p FROM profit_aggregate_test GROUP BY year",
        "SELECT year, category, SUM(total_profit) AS p FROM profit_aggregate_test GROUP BY year, category",
        "SELECT customer_id, SUM(total_profit) AS p FROM profit_aggregate_test GROUP BY customer_id",
        "SELECT customer_id, year, SUM(total_profit) AS p FROM profit_aggregate_test GROUP BY customer_id, year",
    ]
    totals = [spark.sql(q).agg(F.sum("p")).first()[0] for q in queries]
    assert totals == [Decimal("13.85")] * 4


def test_task5_profit_by_year_values(spark, orders, dims):
    profit_aggregate(enrich_orders(orders, *dims)).createOrReplaceTempView("profit_aggregate_test")
    result = {r.year: r.p for r in spark.sql(
        "SELECT year, SUM(total_profit) AS p FROM profit_aggregate_test GROUP BY year").collect()}
    assert result == {2016: Decimal("5.50"), 2017: Decimal("8.35")}
