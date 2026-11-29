from pyspark.sql import GroupedData, SparkSession
from pyspark.sql import Column, DataFrame, functions as F

class SparkStreaming:
    def __init__(self):
        self.spark: SparkSession = None

    def get_spark_session(self) -> SparkSession:
        if self.spark is None:
            self.spark = SparkSession.builder \
                .appName("spark-processing") \
                .config(
    "spark.jars.packages",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,com.mysql:mysql-connector-j:8.0.33")\
                .getOrCreate()
        return self.spark
    
    def _spark_clear_nondigit(self, df: DataFrame, columns: list) -> DataFrame:
        """
        Remove rows with non-numeric values in specified columns from the DataFrame.
        """
        for column in columns:
            numeric_value = self._numeric_value(df[column])
            df = df.filter(numeric_value.isNotNull() & ~F.isnan(numeric_value))
        return df

    def _numeric_value(self, column: Column) -> Column:
        return F.trim(column.cast("string")).try_cast("double")
    
    def _spark_clear(self, df: DataFrame, columns: list) -> DataFrame:
        """
        Remove rows with None values from the DataFrame.
        """
        df = self._spark_clear_nondigit(df, columns)
        return df.dropna(subset=columns)  
    
    def _spark_join_inner(self, df1: DataFrame, df2: DataFrame, sorted_column) -> DataFrame:
        """
        Union two DataFrames.
        """
        columns2 =set(df2.columns)
        columns1 = set(df1.columns)
        same_cols = columns2.intersection(columns1) - {sorted_column}

        cols = list(same_cols)
        df2 = df2.drop(*cols)

        joined = df1.join(df2, on=sorted_column, how="inner")
        return joined if joined.isStreaming else joined.orderBy(sorted_column)

    def _spark_avg(self, df: DataFrame, group_by_columns: list[str], avg_columns: list[str]) -> DataFrame:
        """
        Calculate the average of a specified column grouped by another column.
        """
        return df.groupBy(*group_by_columns).\
               agg(*[F.avg(self._numeric_value(df[column])).alias(f"avg_{column}") for column in avg_columns]).\
               withColumn("calculated_at", F.current_timestamp())
