from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import *

@dp.table(
    name='finguard.gold_layer.transaction_count_sw',
    comment='sliding window'
)
def count_transactions()->DataFrame:
    df=spark.readStream.table('finguard.silver_layer.transactions')

    df_wm=df.withWatermark('transaction_timestamp','5 minutes')

    sw=df_wm.groupBy(
        window("transaction_timestamp","5 minute","1 minute")
        # 5 min window will make after every 1 minute
    ).agg(
        count("*").alias("transaction_count")
    ).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("transaction_count")
    )
    return sw