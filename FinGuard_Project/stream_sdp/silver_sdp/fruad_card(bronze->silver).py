from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.dataframe import DataFrame

@dp.table(
    name='finguard.silver_layer.fruad_card',
    comment='transformed data from bronze to silver'
)

def fruad_card()->DataFrame:
    bronze_df=spark.readStream.table('finguard.bronze_layer.fruad_cards')

    #transform,allias,upper etc

    cleaned_df=bronze_df.select(
        upper(col("watchlist_id")).alias("watchlist_id"),
        col("watch_type"),
        upper(col("entity_id")).alias("entity_id"),
        upper(col("risk_level")).alias("risk_level"),
        upper(col("action")).alias("action"),
        col("reason_code"),
        col("reason_description"),
        col("status"),
        to_timestamp(col("effective_from"), "dd-MMM-yyyy HH:mm:ss").alias("effective_from"),
        col("reported_by"),
        col("reported_source"),
        col("country"),
        col("city"),
        col("source_file"),
        col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        current_timestamp().alias("silver_ingestion_timestamp")
    )

    return cleaned_df