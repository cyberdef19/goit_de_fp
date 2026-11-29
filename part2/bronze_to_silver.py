from spark_builder import spark
from pathlib import Path

BRONZE_DIR = Path(__file__).resolve().parent /"bronze"
athlete_file = "athlete_bio.csv"
result_file = "athlete_event_results.csv"

athlete_parquet = spark.read.parquet(str(BRONZE_DIR/athlete_file))
result_parquet = spark.read.parquet(str(BRONZE_DIR/result_file))

