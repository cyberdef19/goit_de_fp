from spark_builder import spark
from pathlib import Path

SILVER_DIR = Path(__file__).resolve().parent /"silver"
athlete_file = "athlete_bio.csv"
result_file = "athlete_event_results.csv"

athlete_df = spark.read.parquet(str(BRONZE_DIR / athlete_file))
results_df = spark.read.parquet(str(BRONZE_DIR / result_file))

columns1 = set(athlete_df.columns)
columns2 = set(results_df.columns)

same_cols = columns1.intersection(columns2) - {"athlete_id"}

for column in same_cols:
    results_df = results_df.drop(column)
joined_df = athlete_df.join(results_df, on="athlete_id", how="inner")
