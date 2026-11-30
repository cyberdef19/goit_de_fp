from pathlib import Path
from configs import (
    BRONZE_DIR, 
    SILVER_DIR, 
    WHITESPACE, 
    UNWANTED_CHARACTERS,
    athlete_file,
    result_file
    )
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from spark_builder import spark


def bronze_to_silver():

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
   
    athlete_clean.show()
    result_clean.show()