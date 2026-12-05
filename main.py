import logging

from pipeline.bronze import ingest_bronze
from pipeline.session import build_session
import os

def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = build_session()
    ingest_bronze(spark, input_folder='raw', output_folder=os.path.join('output','bronze'))
    spark.stop()


if __name__ == "__main__":
    main()