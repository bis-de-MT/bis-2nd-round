import logging
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from .common import read_parquet

logger = logging.getLogger(__name__)

FEE_CODES = [
    "M",
    "S",
    "B",
    "D",
    "C2",
    "DOT",
    "PADS",
    "POST",
    "CRUK",
    "AMAZONFEE",
    "BANK CHARGES",
]

# Customers


def reject_customers(df: DataFrame) -> DataFrame:

    # reject null customers or blank ones
    return df.filter(
        (F.col("customer_id").isNull()) | (F.trim("customer_id") == "")
    ).withColumn("rejection_reason", F.lit("null or empty customer ID"))


def clean_customers(df: DataFrame) -> DataFrame:
    # Clean from nulls and empty customer ids
    df = df.filter(~((F.col("customer_id").isNull()) | (F.trim("customer_id") == "")))
    # cast customer id to int
    df = df.withColumn("customer_id", F.col("customer_id").cast("int"))
    # Flag the customers having multiple countries and take the first in alphabetical order
    df = df.groupBy("customer_id").agg(
        F.min("country").alias("country"),
        (F.countDistinct("country") > 1).alias("duplicated_country"),
    )
    return df


def silver_customers(
    spark,
    input_folder: str,
    output_folder: str,
) -> None:
    """
    Read customer bronze, write customer silver
    """

    df = read_parquet(
        spark,
        os.path.join(input_folder, "customers.parquet"),
    )
    # rename columns
    df = df.withColumnRenamed("CustomerID", "customer_id").withColumnRenamed(
        "Country", "country"
    )
    rejected_customers = reject_customers(df)
    rejected_customers.write.mode("overwrite").parquet(
        os.path.join(output_folder, "rejected", "customers.parquet")
    )

    cleaned_customers = clean_customers(df)
    cleaned_customers.write.mode("overwrite").parquet(
        os.path.join(output_folder, "customers.parquet")
    )


# Products


def silver_products(
    spark,
    input_folder: str,
    output_folder: str,
) -> None:
    """
    Read products bronze, write products silver
    """

    df = read_parquet(
        spark,
        os.path.join(input_folder, "products.parquet"),
    )
    # rename columns
    df = (
        df.withColumnRenamed("StockCode", "stock_code")
        .withColumnRenamed("Description", "description")
        .withColumnRenamed("UnitPrice", "unit_price")
    )

    rejected_products = reject_products(df)
    rejected_products.write.mode("overwrite").parquet(
        os.path.join(output_folder, "rejected", "products.parquet")
    )

    cleaned_products = clean_products(df)
    cleaned_products.write.mode("overwrite").parquet(
        os.path.join(output_folder, "products.parquet")
    )


def reject_products(df: DataFrame) -> DataFrame:
    df = df.filter(
        (F.col("unit_price").isNull())
        | (~F.regexp("unit_price", F.lit(r"^[0-9]+(\.[0-9]+)?$")))
    )
    df = df.withColumn("rejection_reason", F.lit("malformed price"))

    return df


def clean_products(df: DataFrame) -> DataFrame:
    """
    Implement cleaning logic for products in silver
    """

    # remove malformed unit prices
    df = df.filter(F.regexp("unit_price", F.lit(r"^[0-9]+(\.[0-9]+)?$")))

    # trim and upper
    df = df.withColumn("stock_code", F.trim(F.upper("stock_code")))
    df = df.withColumn("description", F.trim("description"))
    # Cast unit price to decimal
    df = df.withColumn("unit_price", F.col("unit_price").cast(DecimalType(10, 2)))
    # is_real_name: true when the description is in capitals
    df = df.withColumn(
        "is_real_name",
        (F.col("description") == F.upper(F.col("description")))
        & (F.col("description").isNotNull())
        & (F.trim(F.col("description")) != "")
        & (F.col("description").rlike("[A-Z]")),
    )
    # add product type (fee vs merchandise)
    df = df.withColumn(
        "product_type",
        F.when(F.upper("stock_code").isin(FEE_CODES), "fee").otherwise("merchandise"),
    )
    # flag 0 prices
    df = df.withColumn("is_zero_price", F.col("unit_price") == 0)
    # snapshot date
    df = df.withColumnRenamed("delivery_date", "snapshot_date")

    # Apply the one price per row logic described in model
    df = pick_one_price_per_code(df)

    return df


def pick_one_price_per_code(df: DataFrame) -> DataFrame:

    w = Window.partitionBy("snapshot_date", "stock_code").orderBy(
        F.col("is_real_name").desc(),
        F.col("description").asc_nulls_last(),
        F.col("unit_price").asc(),
    )

    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")


# Orders


def reject_orders(df: DataFrame) -> DataFrame:
    """
    Implement rejection logic on silver for orders
    """

    # filter out malformed dates and quantities
    df = df.withColumn(
        "reject_reason",
        F.when(
            F.to_timestamp("invoice_date", "M/d/yyyy H:mm").isNull(),
            F.lit("malformed invoice date"),
        )
        .when(~F.regexp("quantity", F.lit(r"^-?[0-9]+$")), F.lit("malphormed quantity"))
        .when(F.col("quantity").isNull(), F.lit("null quantity")),
    )
    df = df.filter(~is_valid_order())
    return df


def is_valid_order():
    return (
        (F.to_timestamp("invoice_date", "M/d/yyyy H:mm").isNotNull())
        & (F.regexp("quantity", F.lit(r"^-?[0-9]+$")))
        & (F.col("quantity").isNotNull())
    )


def clean_orders(df: DataFrame) -> DataFrame:
    """
    Clean orders raw export and return the cleaned df.
    """
    df = df.filter(is_valid_order())

    df = (
        df.withColumn("invoice_no", F.trim(F.upper("invoice_no")))
        .withColumn("stock_code", F.trim(F.upper("stock_code")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn(
            "invoice_ts", F.to_timestamp(F.col("invoice_date"), "M/d/yyyy H:mm")
        )
        .withColumn("customer_id", F.col("customer_id").cast("int"))
        .drop("delivery_date")
        .drop("invoice_date")
        .dropDuplicates()
    )

    # add line type
    df = df.withColumn(
        "line_type",
        F.when(F.col("invoice_no").startswith("A"), F.lit("debt adjustment"))
        .when(F.col("invoice_no").startswith("C"), F.lit("cancellation"))
        .when(F.col("quantity") < 0, F.lit("stock adjustment"))
        .when(
            (F.regexp(F.substring(F.col("invoice_no"), 0, 1), F.lit(r"[0-9]")))
            & (F.col("stock_code").isin(FEE_CODES)),
            F.lit("fees"),
        )
        .otherwise("sale"),
    )

    return df


def silver_orders(spark, input_folder: str, output_folder: str) -> None:
    """
    Read orders bronze, write orders silver
    """

    df = read_parquet(
        spark,
        os.path.join(input_folder, "orders.parquet"),
    )
    # rename columns
    df = df.withColumnsRenamed(
        {
            "InvoiceNo": "invoice_no",
            "StockCode": "stock_code",
            "Quantity": "quantity",
            "InvoiceDate": "invoice_date",
            "CustomerID": "customer_id",
        }
    )

    rejected_orders = reject_orders(df)
    rejected_orders.write.mode("overwrite").parquet(
        os.path.join(output_folder, "rejected", "orders.parquet")
    )

    cleaned_orders = clean_orders(df)
    cleaned_orders.write.mode("overwrite").parquet(
        os.path.join(output_folder, "orders.parquet")
    )


def ingest_silver(spark, input_folder: str, output_folder: str) -> None:
    """
    Wrapper for silver layer
    """

    # Customers
    silver_customers(
        spark,
        input_folder,
        output_folder,
    )

    # Products
    silver_products(
        spark,
        input_folder,
        output_folder,
    )

    # Orders
    silver_orders(spark, input_folder, output_folder)
