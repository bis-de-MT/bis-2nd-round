import logging

from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    """
    Read parquet into dataframe.
    """
    logger.info(f"Reading from {path}")
    df = spark.read.parquet(path)
    return df
