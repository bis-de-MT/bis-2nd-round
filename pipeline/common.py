from pyspark.sql import SparkSession, functions as F, DataFrame, Window
import logging
import os
import datetime
from pyspark.sql.types import StringType, StructField, StructType, IntegerType, FloatType

logger = logging.getLogger(__name__)

def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    '''
    Read parquet into dataframe.
    '''
    logger.info(f'Reading from {path}')
    df = spark.read.parquet(path)
    return df