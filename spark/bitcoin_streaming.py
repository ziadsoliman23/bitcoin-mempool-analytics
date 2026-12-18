from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, DoubleType, IntegerType, BooleanType
)

spark = SparkSession.builder \
    .appName("Bitcoin-Blockchain-Streaming") \
    .getOrCreate()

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

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "bitcoin-transaction-details") \
    .option("startingOffsets", "latest") \
    .load()

json_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

query = json_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Bitcoin Structured Streaming started...")
query.awaitTermination()
