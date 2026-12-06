import logging
import os
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

logger = logging.getLogger(__name__)


def read_raw_csv(
    spark: SparkSession, path: str, schema: StructType, options: dict | None
) -> DataFrame:
    """
    Read csv into dataframe.
    """
    logger.info(f"Reading from {path}")
    if options:
        df = spark.read.schema(schema).options(**options).csv(path)
    else:
        df = spark.read.schema(schema).csv(path)
    return df


def add_metadata(df: DataFrame) -> DataFrame:
    """
    Add ingestion metadata
    """
    return df.withColumn("delivery_date", F.lit(date.today().isoformat()).cast("date"))


def ingest_raw(
    spark, schema: StructType, input_path: str, output_path: str, options: dict | None
) -> None:
    """
    Ingest customers and write to bronze
    """
    df = read_raw_csv(spark, input_path, schema, options)
    df = add_metadata(df)
    write_parquet_bronze(df, output_path)


def ingest_bronze(spark, input_folder: str, output_folder: str) -> None:
    """
    Ingest bronze layer
    """

    # Customers
    ingest_raw(
        spark,
        StructType(
            [
                StructField("CustomerID", StringType()),
                StructField("Country", StringType()),
            ]
        ),
        os.path.join(input_folder, "customers.csv"),
        os.path.join(output_folder, "customers.parquet"),
        {"header": True},
    )

    # Products
    ingest_raw(
        spark,
        StructType(
            [
                StructField("StockCode", StringType()),
                StructField("Description", StringType()),
                StructField("UnitPrice", StringType()),
            ]
        ),
        os.path.join(input_folder, "products.csv"),
        os.path.join(output_folder, "products.parquet"),
        {"header": True, "escape": '"'},
    )

    # Orders
    ingest_raw(
        spark,
        StructType(
            [
                StructField("InvoiceNo", StringType()),
                StructField("StockCode", StringType()),
                StructField("Quantity", StringType()),
                StructField("InvoiceDate", StringType()),
                StructField("CustomerID", StringType()),
            ]
        ),
        os.path.join(input_folder, "orders.csv"),
        os.path.join(output_folder, "orders.parquet"),
        {"header": True},
    )


def write_parquet_bronze(df: DataFrame, path: str) -> None:

    df.write.mode("overwrite").partitionBy("delivery_date").parquet(path)
    logger.info(f"Written to {path}")
