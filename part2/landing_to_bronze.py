from spark_builder import spark
from configs import BASE_URL, LANDING_DIR, BRONZE_DIR, athlete_file, result_file
from pathlib import Path
from urllib.request import urlretrieve

from spark_builder import spark

def landing_to_bronze():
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

    athlete_df = spark.read.csv(str(athletes_path), header=True)
    athlete_df.write.mode("overwrite").parquet(str(BRONZE_DIR / athlete_file))
    results_df = spark.read.csv(str(results_path), header=True)
    results_df.write.mode("overwrite").parquet(str(BRONZE_DIR /result_file))
    
    athlete_df.show()
    results_df.show()
