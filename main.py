import logging

from pipeline.bronze import ingest_bronze
from pipeline.silver import ingest_silver
from pipeline.session import build_session
import os

def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = build_session()

    bronze_folder = os.path.join('output', 'bronze')
    silver_folder = os.path.join('output', 'silver')

    # bronze
    ingest_bronze(spark, input_folder='raw', output_folder=bronze_folder)
    
    # silver
    ingest_silver(spark, input_folder=bronze_folder, output_folder=silver_folder)

    spark.stop()


if __name__ == "__main__":
    main()