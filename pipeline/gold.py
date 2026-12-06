import logging
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from .common import read_parquet

logger = logging.getLogger(__name__)


def build_dim_customer(spark, df: DataFrame) -> DataFrame:
    """
    From customers silver to dim_customer gold
    """

    unknown_customer = spark.createDataFrame(
        [(-1, "Unknown", False)],
        "customer_id int, country string, duplicated_country boolean",
    )
    df = df.unionByName(unknown_customer)
    df = df.withColumnRenamed("duplicated_country", "has_multiple_countries")
    # add customer_key
    df = df.withColumn("customer_key", F.md5(F.col("customer_id").cast("string")))

    return df.select(
        ["customer_key", "customer_id", "country", "has_multiple_countries"]
    )


def build_dim_product(df: DataFrame) -> DataFrame:
    """
    From silver products to dim products (gold)
    """

    df = df.withColumn("product_key", F.md5(F.col("stock_code").cast("string")))
    # keep only latest snapshot date
    w = Window.partitionBy("product_key").orderBy(F.col("snapshot_date").desc())
    df = df.withColumn("rn", F.row_number().over(w)).filter("rn=1").drop("rn")

    return df.select(
        ["product_key", "stock_code", "description", "unit_price", "product_type"]
    )


def build_fact_order_line(
    orders: DataFrame, dim_customer: DataFrame, dim_product: DataFrame
) -> DataFrame:
    """
    Fraom silver orders to fact orders (gold)
    """

    orders = orders.withColumn(
        "customer_id",
        F.when(F.col("customer_id").isNull(), -1).otherwise(F.col("customer_id")),
    )
    orders = orders.join(dim_customer, "customer_id", "left")
    orders = orders.join(dim_product, "stock_code", "left")
    # line_amount is quantity times unit price
    orders = orders.withColumn(
        "line_amount",
        (F.col("quantity") * F.col("unit_price")).cast(DecimalType(18, 2)),
    )
    # Hashed key
    orders = orders.withColumn(
        "line_key",
        F.md5(
            F.concat_ws(
                "|",
                F.col("invoice_no"),
                F.col("stock_code"),
                F.col("quantity"),
                F.col("invoice_ts"),
                F.col("customer_id"),
            )
        ),
    )

    # keep only relevant cols
    orders = orders.select(
        [
            "line_key",
            "product_key",
            "customer_key",
            "invoice_no",
            "invoice_ts",
            "line_type",
            "quantity",
            "unit_price",
            "line_amount",
        ]
    )
    return orders


def gold_customers(
    spark,
    input_folder: str,
    output_folder: str,
) -> None:
    df = read_parquet(
        spark,
        os.path.join(input_folder, "customers.parquet"),
    )
    dim_customer = build_dim_customer(spark, df)

    dim_customer.write.mode("overwrite").parquet(
        os.path.join(output_folder, "dim_customer.parquet")
    )


def gold_products(
    spark,
    input_folder: str,
    output_folder: str,
) -> None:
    df = read_parquet(
        spark,
        os.path.join(input_folder, "products.parquet"),
    )
    dim_customer = build_dim_product(df)
    dim_customer.write.mode("overwrite").parquet(
        os.path.join(output_folder, "dim_product.parquet")
    )


def gold_orders(
    spark,
    input_folder: str,
    output_folder: str,
) -> None:
    orders = read_parquet(
        spark,
        os.path.join(input_folder, "orders.parquet"),
    )
    dim_customer = read_parquet(
        spark, os.path.join(output_folder, "dim_customer.parquet")
    )
    dim_product = read_parquet(
        spark, os.path.join(output_folder, "dim_product.parquet")
    )
    fact_order_line = build_fact_order_line(orders, dim_customer, dim_product)

    expected_row_count = orders.count()
    current_row_count = fact_order_line.count()
    if expected_row_count != current_row_count:
        raise ValueError(
            f"row count changed: {expected_row_count} in, {current_row_count} out"
        )
    fact_order_line.write.mode("overwrite").parquet(
        os.path.join(output_folder, "fact_order_line.parquet")
    )


def ingest_gold(spark, input_folder: str, output_folder: str) -> None:
    """
    Wrapper for gold layer
    """

    # Customers
    gold_customers(
        spark,
        input_folder,
        output_folder,
    )

    # Products
    gold_products(
        spark,
        input_folder,
        output_folder,
    )

    # Orders
    gold_orders(spark, input_folder, output_folder)
