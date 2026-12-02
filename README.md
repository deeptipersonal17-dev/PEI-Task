# PEI Task - E-commerce Sales Pipeline (Databricks)

This repo has my solution for the PEI data engineering task. I built the pipeline in Databricks Free Edition (serverless, Unity Catalog) using PySpark for tasks 1-4 and SQL for task 5. The business logic is tested with pytest.

Source files: `Customer.xlsx`, `Products.csv`, `Orders.json`. I uploaded them to a Unity Catalog volume at `/Volumes/workspace/landing/raw_files/`.

## Approach

I followed the bronze / silver / gold (medallion) pattern:

- **bronze** - raw tables, one per source file. I kept every column as string so a bad value can't break the load, and added `_source_file` and `_ingested_at` for lineage.
- **silver** - cleaned and typed customers, products and orders. The orders table is joined with customers and products to get the enriched master table.
- **gold** - profit aggregate by year, category, sub-category and customer.

Task 5 queries run on the gold table, so they only read ~8k rows instead of every order line.

## Files

| File | What it does |
|---|---|
| `00_setup.py` | creates the schemas (landing, bronze, silver, gold) and the volume |
| `01_raw_tables.py` | task 1 - loads the CSV, JSON and Excel files into bronze tables |
| `02_enriched_tables.py` | task 2 - cleans customers and products |
| `03_orders_enriched.py` | task 3 - cleans orders, quarantines bad rows, joins customer and product details |
| `04_profit_aggregate.py` | task 4 - builds the aggregate and checks the totals match |
| `05_profit_queries.py` | task 5 - the four SQL queries |
| `transformations.py` | the cleaning / join / aggregation logic as functions so it can be unit tested |
| `conftest.py`, `test_*.py` | pytest tests |
| `run_pytest.py` | notebook to run the tests on Databricks |
| `*.html` | notebook exports with the outputs, so results can be seen without running anything |

In the workspace, `transformations.py` is in a `src/` folder and the test files are in a `tests/` folder.

Tables created:

- `workspace.bronze.customers_raw`, `products_raw`, `orders_raw`
- `workspace.silver.customers_enriched`, `products_enriched`, `orders_enriched`, `orders_quarantine`
- `workspace.gold.profit_aggregate`

## Data issues I found and how I handled them

While profiling the data I found a few problems:

- **Customer names with junk in them** - e.g. `Gary567 Hansen`, `Bi1l Donatelli`, `Tho   12 =-.mas Boland`, `C@thy Armstrong`. I clean these with regex (look-alike characters like 1/0/5/@ inside names, digits and symbols, extra spaces). I made sure real names like `O'Rourke`, `Corey-Lock` and `Bühler` are not changed. The original value is kept in `customer_name_raw`.
- **Missing customer names** - kept as null, shown as `Unknown` in orders.
- **Phone numbers** - lots of formats, plus `#ERROR!` values and fragments like `-6181`. Valid ones are standardised to `555-123-4567`, invalid ones become null.
- **ZIP codes** - Excel dropped leading zeros (`2135` instead of `02135`), so I pad them back to 5 digits.
- **Duplicate products** - 33 product IDs appear twice in Products.csv with slightly different names/states. If I kept both rows the join with orders would duplicate order lines and double count profit, so I keep one row per product ID (first by name, then state, so the result is always the same) and store `source_row_count`.
- **Orders with unknown products** - 204 order lines have product IDs that don't exist in Products.csv. I used a left join so these lines aren't lost; category and sub-category are set to `Unknown` and `is_product_found = false`.
- **Dates** - they are day-first (`21/8/2016`). I parse with `d/M/yyyy`, and use `try_to_timestamp` so an invalid date becomes null instead of failing the job (serverless runs in ANSI mode).
- **Bad numbers / missing keys** - I use `try_cast`, and any order without row id, order id, valid date, customer, product, positive quantity, amount or profit goes to `orders_quarantine` instead of being dropped silently. (The given data has 0 such rows, but the check is there for future files.)

## Assumptions

1. `Price` in Orders.json is the line amount, not unit price (7 x 81.882 = 573.17), so I named it `sales_amount`.
2. Profit is rounded to 2 decimals (half up) at order line level and stored as `decimal(14,2)`. I used decimals instead of float so totals add up exactly.
3. Year means order year.
4. In the aggregate, customer is `customer_id` + `customer_name`, because the id is the real key.
5. For duplicate products the category and sub-category are the same in both rows, so picking one doesn't change any profit numbers.
6. Orders with unknown customer/product are kept as `Unknown` rather than dropped, so total profit is complete.
7. Column names are converted to snake_case because Delta doesn't allow spaces in column names.

## Results

- Raw rows: 793 customers, 1,851 products, 9,994 orders
- Enriched: 793 customers, 1,818 products (1,851 minus 33 duplicates), 9,994 order lines
- Aggregate: 8,129 rows
- Total profit: **278,417.03** (same in orders_enriched, the aggregate and all the task 5 queries)

Profit by year:

| Year | Profit |
|---|---|
| 2014 | 39,185.75 |
| 2015 | 63,073.09 |
| 2016 | 65,073.23 |
| 2017 | 111,084.96 |

## Tests

I moved the logic into functions in `transformations.py` (they take a DataFrame and return a DataFrame, no reading/writing tables) so I could test them on small DataFrames where I know the expected answer. I used `pytest.mark.parametrize` to run the same test with many inputs.

149 test cases in total, all passing:

- `test_cleaning_rules.py` (70) - blank/error values, name cleaning (and making sure good names are untouched), phone numbers, dates incl. leap year and invalid dates, profit rounding incl. negative values
- `test_customers_products.py` (33) - missing/duplicate customer ids, zip codes, emails, addresses, bad prices, duplicate products and that the chosen row doesn't depend on input order
- `test_orders_and_aggregate.py` (35) - order types, each quarantine rule, no rows lost between valid and quarantine, joins don't lose or duplicate rows, Unknown handling, aggregate sums and grain, task 5 rollups all give the same total. One test shows that without de-duplicating products the join would create extra lines.
- `test_data_validation.py` (11) - checks on the actual tables: row counts, unique keys, raw = enriched + quarantine, total profit and profit by year. These are skipped if the tables don't exist.

The test run output is in `run_pytest.html`.

## How to run

1. Run `00_setup` and upload the three files to `/Volumes/workspace/landing/raw_files/`
2. Run notebooks 01 to 05 in order
3. Run `run_pytest` (installs pytest and runs the tests folder)

The unit tests also run locally with `pip install pyspark pytest pandas openpyxl` and `pytest tests`.

## Some design choices

- Only built-in Spark functions, no Python UDFs, so everything runs in the Spark engine.
- Customers and products are small, so I broadcast them in the join to avoid shuffling the orders table.
- Notebook 04 has an assert that the aggregate profit equals the order line profit, so a wrong aggregate would fail instead of being saved.

## What I would add for production

- Incremental loads with Auto Loader and MERGE instead of overwriting the tables
- Lakeflow / DLT expectations for the data quality rules
- A Databricks Job to run the notebooks in order with the tests as a step before the load
- Liquid clustering on `order_year` / `customer_id` if the data gets large
