from datetime import datetime
from decimal import Decimal

from pyspark.sql import functions as F

from pipeline.gold import build_fact_order_line


def test_build_fact_order_line(spark):
    dim_customer = spark.createDataFrame(
        [
            ("ck1", 123, "UK", False),
            ("ck2", 124, "Spain", True),
            ("ck3", -1, "Unknown", True),
        ],
        "customer_key string, customer_id int, country string, has_multiple_countries boolean",
    )
    dim_product = spark.createDataFrame(
        [
            ("pk1", "2845F", "some stock", Decimal("3.20"), "merchandise"),
            ("pk2", "AMAZONFEE", "AMAZON FEE", Decimal("6.20"), "fee"),
        ],
        "product_key string, stock_code string, description string, unit_price decimal(10,2), product_type string",
    )
    orders = spark.createDataFrame(
        [
            ("555555", "2845F", 2, 123, datetime(2020, 1, 1, 10, 0), "sale"),
            ("666666", "AMAZONFEE", 1, None, datetime(2020, 1, 1, 11, 0), "fees"),
            ("777777", "2845F", -2, 124, datetime(2020, 1, 1, 22, 0), "sale"),
        ],
        "invoice_no string, stock_code string, quantity int, customer_id int, invoice_ts timestamp, line_type string",
    )

    fact_order_line = build_fact_order_line(orders, dim_customer, dim_product)

    assert orders.count() == fact_order_line.count()
    # the null-customer line carries the Unknown row's customer_key,
    assert fact_order_line.filter(F.col("customer_key") == "ck3").count() == 1
    # line_amount equals quantity times price for one line
    result = {r.invoice_no: r for r in fact_order_line.collect()}
    assert float(result["555555"].line_amount) == 6.4
