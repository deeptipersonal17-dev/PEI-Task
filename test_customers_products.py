"""Unit tests for Task 2: clean_customers, clean_products, dedupe_products."""
from decimal import Decimal

import pytest

from transformations import clean_customers, clean_products, dedupe_products

CUSTOMER_COLS = ("customer_id string, customer_name string, email string, phone string, address string, "
                 "segment string, country string, city string, state string, postal_code string, region string")
PRODUCT_COLS = ("product_id string, category string, sub_category string, product_name string, "
                "state string, price_per_product string")


def customer(**overrides):
    row = dict(customer_id="AA-10315", customer_name="Alex Avila", email="alex@example.com",
               phone="421.580.0902", address="1 Main St", segment="Consumer", country="United States",
               city="Austin", state="Texas", postal_code="78701", region="Central")
    row.update(overrides)
    return tuple(row.values())


def product(**overrides):
    row = dict(product_id="FUR-CH-1", category="Furniture", sub_category="Chairs",
               product_name="Task Chair", state="Texas", price_per_product="81.882")
    row.update(overrides)
    return tuple(row.values())


@pytest.fixture
def one_customer(spark):
    return lambda **o: clean_customers(spark.createDataFrame([customer(**o)], CUSTOMER_COLS)).collect()


# ---------------------------------------------------------------- customers
def test_clean_customer_has_all_expected_columns(spark):
    out = clean_customers(spark.createDataFrame([customer()], CUSTOMER_COLS))
    assert out.columns == ["customer_id", "customer_name", "customer_name_raw", "email", "phone", "address",
                           "segment", "country", "city", "state", "postal_code", "region"]


def test_customer_name_is_repaired_and_original_kept(one_customer):
    row = one_customer(customer_name="Gary567 Hansen")[0]
    assert (row.customer_name, row.customer_name_raw) == ("Gary Hansen", "Gary567 Hansen")


def test_customer_id_is_trimmed_and_upper_cased(one_customer):
    assert one_customer(customer_id="  aa-10315 ")[0].customer_id == "AA-10315"


@pytest.mark.parametrize("bad_id", [None, "", "   ", "#ERROR!"])
def test_customer_without_id_is_dropped(one_customer, bad_id):
    assert one_customer(customer_id=bad_id) == []


def test_duplicate_customer_ids_keep_one_row(spark):
    df = spark.createDataFrame([customer(), customer(city="Dallas")], CUSTOMER_COLS)
    assert clean_customers(df).count() == 1


def test_customer_with_missing_name_is_kept_with_null_name(one_customer):
    rows = one_customer(customer_name="")
    assert len(rows) == 1 and rows[0].customer_name is None


@pytest.mark.parametrize("raw, expected", [("2135", "02135"), ("501", "00501"), ("78701", "78701"),
                                           ("2135.0", "02135"), ("ABCDE", None), ("", None)])
def test_postal_code_leading_zeros_restored(one_customer, raw, expected):
    assert one_customer(postal_code=raw)[0].postal_code == expected


@pytest.mark.parametrize("raw, expected", [("Alex@Example.COM", "alex@example.com"), ("not-an-email", None),
                                           ("a@b", None), ("", None)])
def test_email_is_lower_cased_and_validated(one_customer, raw, expected):
    assert one_customer(email=raw)[0].email == expected


def test_invalid_phone_becomes_null_but_customer_is_kept(one_customer):
    rows = one_customer(phone="#ERROR!")
    assert len(rows) == 1 and rows[0].phone is None


def test_address_newlines_are_flattened(one_customer):
    assert one_customer(address="1 Main St\nApt 4\n Austin")[0].address == "1 Main St, Apt 4, Austin"


# ---------------------------------------------------------------- products
def test_product_price_is_decimal(spark):
    row = clean_products(spark.createDataFrame([product()], PRODUCT_COLS)).first()
    assert row.price_per_product == Decimal("81.8820")


@pytest.mark.parametrize("bad_price", ["abc", "", "#ERROR!", None])
def test_bad_product_price_becomes_null_without_failing(spark, bad_price):
    row = clean_products(spark.createDataFrame([product(price_per_product=bad_price)], PRODUCT_COLS)).first()
    assert row.price_per_product is None


@pytest.mark.parametrize("bad_id", [None, "", "  "])
def test_product_without_id_is_dropped(spark, bad_id):
    assert clean_products(spark.createDataFrame([product(product_id=bad_id)], PRODUCT_COLS)).count() == 0


def test_duplicate_product_ids_become_one_row(spark):
    df = spark.createDataFrame([product(product_name="Zebra Chair", state="Ohio"),
                                product(product_name="Apple Chair", state="Utah"),
                                product(product_id="TEC-AC-1", category="Technology", sub_category="Accessories")],
                               PRODUCT_COLS)
    out = {r.product_id: r for r in clean_products(df).collect()}
    assert len(out) == 2
    assert out["FUR-CH-1"].product_name == "Apple Chair"     # alphabetically first
    assert out["FUR-CH-1"].source_row_count == 2
    assert out["TEC-AC-1"].source_row_count == 1


def test_duplicate_choice_does_not_depend_on_input_order(spark):
    rows = [product(product_name="Zebra Chair"), product(product_name="Apple Chair")]
    a = clean_products(spark.createDataFrame(rows, PRODUCT_COLS)).first().product_name
    b = clean_products(spark.createDataFrame(list(reversed(rows)), PRODUCT_COLS)).first().product_name
    assert a == b == "Apple Chair"


def test_same_name_duplicates_are_ordered_by_state(spark):
    df = spark.createDataFrame([product(state="Texas"), product(state="Alabama")], PRODUCT_COLS)
    assert clean_products(df).first().state == "Alabama"


def test_dedupe_products_keeps_unique_products_unchanged(spark):
    df = spark.createDataFrame([("P1", "A", "X"), ("P2", "B", "Y")], "product_id string, product_name string, state string")
    assert sorted(r.product_id for r in dedupe_products(df).collect()) == ["P1", "P2"]
