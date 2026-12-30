from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
from pyspark.sql.functions import col
from pyspark.sql import functions as F

@dp.table(
name="finguard.bronze_layer.transactions"
,comment="Transctions raw stream data ingested by Kafka"
)
def transactions_bronze() -> DataFrame:
        
    #data & keys(kafka)
    bootstrap =
    secret=
    key=
    topic='topic_finguard_01'

    jaas_config=f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{key}" password="{secret}";'

    streaming_df=(spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers",bootstrap)
              .option("subscribe",topic)
            .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas_config)
        .option("startingOffsets","earliest")
        .load()
    )

    parsed_streaming_df=streaming_df.select(
    col("key").cast("string"),
    col("value").cast("string"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("timestampType"),
    F.current_timestamp().alias("ingestion_timestamp")
    )

    return parsed_streaming_df