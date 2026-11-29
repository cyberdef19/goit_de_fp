from pathlib import Path

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from spark_builder import spark

BRONZE_DIR = Path(__file__).resolve().parent / "bronze"
SILVER_DIR = BRONZE_DIR.parent / "silver"
athlete_file = "athlete_bio.csv"
result_file = "athlete_event_results.csv"

WHITESPACE = r"(?U)\s+"
UNWANTED_CHARACTERS = r"""[^\p{L}\p{M}\p{N} ,.'"’\p{Pd}]"""


def clean_text_columns(df: DataFrame) -> DataFrame:
    columns = []
    for field in df.schema.fields:
        escaped_name = field.name.replace("`", "``")
        column = F.col(f"`{escaped_name}`")
        if isinstance(field.dataType, StringType):
            normalized = F.regexp_replace(column, WHITESPACE, " ")
            cleaned = F.trim(F.regexp_replace(normalized, UNWANTED_CHARACTERS, ""))
            column = F.regexp_replace(cleaned, r" +", " ").alias(field.name)
        columns.append(column)
    return df.select(*columns)


athlete_parquet = spark.read.parquet(str(BRONZE_DIR / athlete_file))
result_parquet = spark.read.parquet(str(BRONZE_DIR / result_file))

athlete_clean = clean_text_columns(athlete_parquet).dropDuplicates()
result_clean = clean_text_columns(result_parquet).dropDuplicates()

athlete_clean.write.mode("overwrite").parquet(str(SILVER_DIR / Path(athlete_file).stem))
result_clean.write.mode("overwrite").parquet(str(SILVER_DIR / Path(result_file).stem))
