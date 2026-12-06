from pyspark.sql import functions as F


def test_spark(spark):
    department = spark.createDataFrame(
        [
            {"id": 1, "name": "PySpark"},
            {"id": 2, "name": "ML"},
            {"id": 2, "name": "Spark SQL"},
        ]
    )
    assert (
        department.groupBy("id")
        .agg(F.count("*").alias("n"))
        .filter("n == 2")
        .first()[0]
        == 2
    )
