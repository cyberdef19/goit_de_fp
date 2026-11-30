from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import to_json, struct, col
from pyspark.sql.types import StructType
import pyspark.sql.functions as F
try:
    from .service import ServiceReader, ServiceWriter
except ImportError:
    from service import ServiceReader, ServiceWriter

class KafkaOperation:
    def __init__(self, 
                 spark: SparkSession,
                 bootstrap_servers: str,
                 topic: str,
                 username: str = None,
                 password: str = None,
                 security_protocol: str = None,
                 sasl_mechanism: str = None):
        
        self.format="kafka"
        self._spark = spark
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._username = username
        self._password = password
        self._security_protocol = security_protocol
        self._sasl_mechanism = sasl_mechanism

    def _connection_options(self) -> dict[str, str]:
        options = {
            "kafka.bootstrap.servers": self._bootstrap_servers,
            "kafka.security.protocol": self._security_protocol or "PLAINTEXT",
        }
        if options["kafka.security.protocol"].upper().startswith("SASL_"):
            options["kafka.sasl.mechanism"] = self._sasl_mechanism
            options["kafka.sasl.jaas.config"] = (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{self._username}" password="{self._password}";'
            )
        return options

class KafkaReader(KafkaOperation, ServiceReader):
        def _spark_read(self, schema: StructType) -> DataFrame:
            raw_df = self._spark.readStream.\
                   format(self.format).\
                   options(**self._connection_options()).\
                   option("subscribe", self._topic).\
                   option("startingOffsets", "earliest").\
                   load()
            return raw_df.select(F.from_json(F.col("value").cast("string"), schema).alias("data")).\
                   select("data.*")

class KafkaWriter(KafkaOperation, ServiceWriter):
        
        def _spark_write(self, df: DataFrame, mode: str = "append") -> None:
            """Write a batch DataFrame, including a foreachBatch micro-batch, to Kafka."""
            kafka_df = df.select(
                to_json(
                    struct(*[col(c) for c in df.columns]),
                    options={"ignoreNullFields": "false"},
                ).alias("value")
            )
            kafka_df.write.\
               format(self.format).\
               options(**self._connection_options()).\
               option("topic", self._topic).\
               mode(mode).\
               save()
