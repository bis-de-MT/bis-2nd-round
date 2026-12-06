import logging
import os

from pipeline.bronze import ingest_bronze
from pipeline.gold import ingest_gold
from pipeline.queries import run_queries
from pipeline.session import build_session
from pipeline.silver import ingest_silver


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = build_session()

    bronze_folder = os.path.join('output', 'bronze')
    silver_folder = os.path.join('output', 'silver')
    gold_folder = os.path.join('output', 'gold')

    # bronze
    ingest_bronze(spark, input_folder='raw', output_folder=bronze_folder)
    
    # silver
    ingest_silver(spark, input_folder=bronze_folder, output_folder=silver_folder)

    # gold
    ingest_gold(spark, input_folder=silver_folder, output_folder=gold_folder)
    
    # run queries
    run_queries(spark, silver_folder=silver_folder, gold_folder=gold_folder)
    
    spark.stop()


if __name__ == "__main__":
    main()