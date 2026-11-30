from spark_builder import spark
from pathlib import Path
import pyspark.sql.functions as F
from configs import (
     SILVER_DIR,
     GOLD_DIR,
     athlete_file,
     result_file,
     avg_stats
)


def silver_to_gold():
    athlete_df = spark.read.parquet(str(SILVER_DIR / Path(athlete_file).stem))
    results_df = spark.read.parquet(str(SILVER_DIR / Path(result_file).stem))

    columns1 = set(athlete_df.columns)
    columns2 = set(results_df.columns)

    same_cols = columns1.intersection(columns2) - {"athlete_id"}

    for column in same_cols:
        results_df = results_df.drop(column)
    joined_df = athlete_df.join(results_df, on="athlete_id", how="inner")

    avg_df = joined_df.groupBy("sport", "sex", "country_noc", "medal").\
            agg(
                F.avg(F.trim(F.col("height")).cast("string").try_cast("double")).alias("avg_height"),
                F.avg(F.trim(F.col("weight")).cast("string").try_cast("double")).alias("avg_weight")
            ).withColumn("calculated_at", F.current_timestamp())

    avg_df.write.mode("overwrite").parquet(str(GOLD_DIR/avg_stats))
    avg_df.show()


            


