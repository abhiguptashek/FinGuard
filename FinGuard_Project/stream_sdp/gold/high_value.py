# we will write code through which we will join customer and transaction to find out the fruad transaction and will tranform it and move it to gold layer

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame

@dp.table(name='finguard.gold_layer.fruad',comment='fruad transactions')

def fruad_transactions()->DataFrame:
    customers=spark.read.table('finguard.silver_layer.customers')
    transactions=spark.readStream.table('finguard.silver_layer.transactions')

    #stream-static join
    joined_df=(transactions.join(customers,transactions.customer_id==customers.customer_id,"left")
                .filter(F.col("amount")>F.col("transaction_limit"))
                .select(
                    F.concat_ws("-",F.lit("ALERT"),F.col("transaction_id")).alias("alert_id"),
                    F.lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
                    F.current_timestamp().alias("alert_timestamp"),
              
                    transactions.transaction_id,
                    transactions.customer_id,
                    customers.email.alias("customer_email"),
                    F.concat_ws(" ",F.col("first_name"),F.col("last_name")).alias("customer_name"),
                    transactions.amount.alias("transaction_amount"),
                    customers.transaction_limit,
                    transactions.currency,
                    transactions.merchant_name,
                    transactions.merchant_category,
                    transactions.transaction_type,
                    transactions.payment_channel,
                    transactions.city,
                    transactions.country,
                    transactions.is_international,
                    transactions.transaction_timestamp,
                    transactions.status 
                )
            )
    return joined_df