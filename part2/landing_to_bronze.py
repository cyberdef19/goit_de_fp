from spark_builder import spark

from pathlib import Path
from urllib.request import urlretrieve

from spark_builder import spark

BASE_URL = "https://ftp.goit.study/neoversity"
LANDING_DIR = Path(__file__).resolve().parent.parent / "landing"
BRONZE_DIR = Path(__file__).resolve().parent /"bronze"
athlete_file = "athlete_bio.csv"
result_file = "athlete_event_results.csv"


def download_csv(filename: str) -> Path:
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    destination = LANDING_DIR / filename

    if not destination.exists():
        partial = destination.with_suffix(".csv.part")
        urlretrieve(f"{BASE_URL}/{filename}", str(partial))
        partial.replace(destination)

    return destination


athletes_path = download_csv("athlete_bio.csv")
results_path = download_csv("athlete_event_results.csv")

df_athletes = spark.read.csv(str(athletes_path), header=True).write.parquet(str(BRONZE_DIR / athlete_file))
df_results = spark.read.csv(str(results_path), header=True).write.parquet(str(BRONZE_DIR /result_file))

