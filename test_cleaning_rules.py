"""Unit tests for the column-level cleaning rules (blank values, names, phones, dates, rounding)."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from transformations import blank_to_null, clean_name, clean_phone, parse_date


def apply(spark, func, value):
    """Run a column function on a single string value and return the result."""
    df = spark.createDataFrame([(value,)], "v string")
    return df.select(func(F.col("v")).alias("out")).first()["out"]


# ---------------------------------------------------------------- blank_to_null
@pytest.mark.parametrize("value", ["", "   ", "#ERROR!", "#N/A", "#VALUE!", "nan", None])
def test_blank_and_spreadsheet_errors_become_null(spark, value):
    assert apply(spark, blank_to_null, value) is None


@pytest.mark.parametrize("value, expected", [("abc", "abc"), ("  abc  ", "abc"), ("0", "0"), ("NA", "NA")])
def test_real_values_are_kept_and_trimmed(spark, value, expected):
    assert apply(spark, blank_to_null, value) == expected


# ---------------------------------------------------------------- clean_name
@pytest.mark.parametrize("raw, expected", [
    ("Bi1l Donatelli", "Bill Donatelli"),        # 1 between letters -> l
    ("Ji11 Stevenson", "Jill Stevenson"),        # 11 -> ll
    ("N0ra Paige", "Nora Paige"),                # 0 -> o
    ("Helen Wa55erman", "Helen Wasserman"),      # 55 -> ss
    ("Maribeth 5chnelling", "Maribeth Schnelling"),  # leading 5 -> S
    ("Karen Dan!els", "Karen Daniels"),          # ! -> i
    ("C@thy Armstrong", "Cathy Armstrong"),      # @ -> a
])
def test_name_lookalike_characters_are_fixed(spark, raw, expected):
    assert apply(spark, clean_name, raw) == expected


@pytest.mark.parametrize("raw, expected", [
    ("Gary567 Hansen", "Gary Hansen"),
    ("Tho   12 =-.mas Boland", "Thomas Boland"),
    ("Kristi;'[]na Nunn", "Kristina Nunn"),
    ("B         ecky Martin", "Becky Martin"),
    ("B*#^%ruce Geld", "Bruce Geld"),
    ("   =--Katharine Harms", "Katharine Harms"),
    ("Brosin34a Hoffman 09", "Brosina Hoffman"),
])
def test_name_junk_is_removed_and_split_words_rejoined(spark, raw, expected):
    assert apply(spark, clean_name, raw) == expected


@pytest.mark.parametrize("raw", ["Doug O'Rourke", "Corey-Lock Smith", "Peter Bühler", "Ann Lee", "Dean percer"])
def test_valid_names_are_not_changed(spark, raw):
    assert apply(spark, clean_name, raw) == raw


@pytest.mark.parametrize("raw, expected", [("Joy Bell-", "Joy Bell"), ("Jason Fortune-", "Jason Fortune"),
                                           ("'Ann Lee", "Ann Lee")])
def test_dangling_apostrophes_and_hyphens_are_dropped(spark, raw, expected):
    assert apply(spark, clean_name, raw) == expected


@pytest.mark.parametrize("raw", [None, "", "   ", "1234 !!", "#ERROR!"])
def test_missing_or_all_junk_name_becomes_null(spark, raw):
    assert apply(spark, clean_name, raw) is None


def test_extra_spaces_are_collapsed(spark):
    assert apply(spark, clean_name, "  Ann    Lee  ") == "Ann Lee"


# ---------------------------------------------------------------- clean_phone
@pytest.mark.parametrize("raw, expected", [
    ("(563)647-4830x5318", "563-647-4830"),      # extension removed
    ("001-542-415-0246x314", "542-415-0246"),    # 001 prefix removed
    ("+1-202-555-0143", "202-555-0143"),         # +1 prefix removed
    ("421.580.0902", "421-580-0902"),
    ("7185624866", "718-562-4866"),
    ("(718) 562 4866", "718-562-4866"),
])
def test_phone_formats_are_standardised(spark, raw, expected):
    assert apply(spark, clean_phone, raw) == expected


@pytest.mark.parametrize("raw", ["#ERROR!", "-6181", "12345", "555-1234", "123456789012", "abc", "", None])
def test_invalid_phones_become_null(spark, raw):
    assert apply(spark, clean_phone, raw) is None


# ---------------------------------------------------------------- parse_date
@pytest.mark.parametrize("raw, expected", [
    ("21/8/2016", date(2016, 8, 21)),
    ("3/10/2014", date(2014, 10, 3)),     # day first: 3 October, not 10 March
    ("01/01/2017", date(2017, 1, 1)),
    ("29/2/2016", date(2016, 2, 29)),     # leap year
    (" 5/6/2015 ", date(2015, 6, 5)),     # surrounding spaces
])
def test_dates_are_parsed_day_first(spark, raw, expected):
    assert apply(spark, parse_date, raw) == expected


@pytest.mark.parametrize("raw", ["31/2/2018", "29/2/2015", "32/1/2016", "1/13/2016", "abc", "", None])
def test_impossible_or_garbage_dates_become_null_without_failing(spark, raw):
    assert apply(spark, parse_date, raw) is None


# ---------------------------------------------------------------- profit rounding (Task 3)
@pytest.mark.parametrize("raw, expected", [
    ("2.345", Decimal("2.35")),     # half-up
    ("-2.345", Decimal("-2.35")),   # negative profit, half away from zero
    ("63.6912", Decimal("63.69")),
    ("10", Decimal("10.00")),
    ("0.004", Decimal("0.00")),
])
def test_profit_is_rounded_half_up_to_2_decimals(spark, raw, expected):
    from transformations import clean_orders
    df = spark.createDataFrame([("1", "O1", "1/1/2016", "2/1/2016", "Std", "C1", "P1", "1", "5", "0", raw)],
                               "row_id string, order_id string, order_date string, ship_date string, "
                               "ship_mode string, customer_id string, product_id string, quantity string, "
                               "price string, discount string, profit string")
    assert clean_orders(df).first()["profit"] == expected
