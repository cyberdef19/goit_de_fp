from configs import kafka_config, mysql_config
from kafka_utils import KafkaReader, KafkaWriter
from mysql_utils import MySQLReader, MySQLWriter
from spark_streaming import SparkStreaming

OUTPUT_TOPIC = "athlete_event_averages"
OUTPUT_TABLE = "neo_data.athlete_event_averages"
CHECKPOINT_LOCATION = "checkpoints/athlete-event-averages"


def main() -> None:
    spark_streaming = SparkStreaming()
    spark = spark_streaming.get_spark_session()
    mysql_options = {
        "spark": spark,
        "jdbc_url": mysql_config["jdbc_url"],
        "username": mysql_config["username"],
        "password": mysql_config["password"],
    }
    kafka_options = {
        "spark": spark,
        "bootstrap_servers": kafka_config["bootstrap_servers"],
        "username": kafka_config.get("username"),
        "password": kafka_config.get("password"),
        "security_protocol": kafka_config["security_protocol"],
        "sasl_mechanism": kafka_config.get("sasl_mechanism"),
    }

    # 1. Зчитуємо фізичні показники атлетів із MySQL.
    data_athletes = MySQLReader(
        **mysql_options, jdbc_table=mysql_config["jdbc_table_athletes"]
    )._spark_read()

    # 2. Відкидаємо рядки з порожнім або нечисловим зростом чи вагою.
    data_athletes_cleaned = spark_streaming._spark_clear(
        data_athletes, ["weight", "height"]
    )

    # 3. Публікуємо результати з MySQL у Kafka та читаємо JSON як DataFrame.
    data_results = MySQLReader(
        **mysql_options, jdbc_table=mysql_config["jdbc_table_results"]
    )._spark_read()

    input_topic = kafka_config["topic_athletes_results"]
    KafkaWriter(**kafka_options, topic=input_topic)._spark_write(data_results)

    athletes_results = KafkaReader(**kafka_options, topic=input_topic)._spark_read(
        data_results.schema
    )

    # 4. Об’єднуємо результати змагань із біоданими за athlete_id.
    df_joined = spark_streaming._spark_join_inner(
        data_athletes_cleaned, athletes_results, sorted_column="athlete_id"
    )

    # 5. Рахуємо середні за спортом, статтю, країною та медаллю і додаємо час розрахунку.
    averages = spark_streaming._spark_avg(
        df_joined,
        group_by_columns=["sport", "sex", "country_noc", "medal"],
        avg_columns=["weight", "height"],
    )

    # 6. Через foreachBatch записуємо кожен мікропакет у Kafka та MySQL.
    writer_averages_kafka = KafkaWriter(**kafka_options, topic=OUTPUT_TOPIC)
    writer_averages_mysql = MySQLWriter(**mysql_options, jdbc_table=OUTPUT_TABLE)

    def write_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            writer_averages_kafka._spark_write(batch_df)
            writer_averages_mysql._spark_write(batch_df)
        finally:
            batch_df.unpersist()

    query = (
        averages.writeStream
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
