from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window,
    count, sum as spark_sum, avg, max as spark_max
)
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("Bitcoin-Event-Time-Analytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("txid", StringType(), True),
    StructField("network", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_sequence", LongType(), True),
    StructField("fee_sat", LongType(), True),
    StructField("fee_btc", DoubleType(), True),
    StructField("fee_rate_sat_vbyte", DoubleType(), True),
    StructField("size_bytes", IntegerType(), True),
    StructField("weight", IntegerType(), True),
    StructField("virtual_size_vbytes", IntegerType(), True),
    StructField("input_count", IntegerType(), True),
    StructField("output_count", IntegerType(), True),
    StructField("total_input_sat", LongType(), True),
    StructField("total_output_sat", LongType(), True),
    StructField("confirmed", BooleanType(), True),
    StructField("block_height", LongType(), True),
    StructField("received_at", StringType(), True)
])

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "bitcoin-transaction-details")
    .option("startingOffsets", "latest")
    .load()
)

transactions = (
    kafka_df
    .selectExpr("CAST(value AS STRING) AS json_data")
    .select(from_json(col("json_data"), schema).alias("data"))
    .select("data.*")
    .filter(col("event_type") == "added")
    .filter(col("txid").isNotNull())
    .withColumn("event_time", to_timestamp(col("received_at")))
    .filter(col("event_time").isNotNull())
)

minute_analytics = (
    transactions
    .withWatermark("event_time", "2 minutes")
    .groupBy(window(col("event_time"), "1 minute"))
    .agg(
        count("*").alias("transaction_count"),
        spark_sum("fee_sat").alias("total_fees_sat"),
        avg("fee_rate_sat_vbyte").alias("average_fee_rate"),
        spark_max("fee_rate_sat_vbyte").alias("highest_fee_rate")
    )
    .select(
        col("window.start").alias("minute_start"),
        col("window.end").alias("minute_end"),
        "transaction_count",
        "total_fees_sat",
        "average_fee_rate",
        "highest_fee_rate"
    )
)

query = (
    minute_analytics.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "/home/bigdata/Banking_Analytics/blockchain/spark/checkpoints/bitcoin_event_time"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("Bitcoin Event Time Analytics Started...")
query.awaitTermination()
