from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, avg,
    sum as spark_sum,
    count,
    max as spark_max,
    lit,
    date_format,
    current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType,
    DoubleType, IntegerType,
    BooleanType
)

# 1. Spark Session
spark = (
    SparkSession.builder
    .appName("Bitcoin-Mempool-Analytics")
    .config("spark.es.nodes", "127.0.0.1")
    .config("spark.es.port", "9200")
    .config("spark.es.nodes.wan.only", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Elasticsearch indexes
METRICS_INDEX = "bitcoin-batch-metrics-v2"
TOP_INDEX = "bitcoin-top-transactions"

# 3. Incoming JSON schema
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

# 4. Kafka stream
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
)

# 5. Process each micro-batch
def process_batch(batch_df, batch_id):

    if len(batch_df.take(1)) == 0:
        print("No new transactions in batch:", batch_id)
        return

    # Calculate metrics

    # Calculate metrics
    metrics = batch_df.agg(
        count("*").alias("transaction_count"),
        spark_sum("fee_sat").alias("total_fees_sat"),
        avg("fee_rate_sat_vbyte").alias("average_fee_rate"),
        avg("virtual_size_vbytes").alias("average_size"),
        spark_max("fee_rate_sat_vbyte").alias("highest_fee_rate")
    ).withColumn("batch_id", lit(batch_id)) \
     .withColumn("source", lit("bitcoin-mempool")) \
     .withColumn(
     "@timestamp",
     date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS")
      )
    # Show metrics
    print("\nBITCOIN MEMPOOL ANALYTICS - Batch", batch_id)
    metrics.show(truncate=False)

    # Write batch metrics to Elasticsearch
    (
        metrics.write
        .format("org.elasticsearch.spark.sql")
        .option("es.mapping.id", "batch_id")
        .mode("append")
        .save(METRICS_INDEX)
    )

    # Top 5 transactions
    top_transactions = (
        batch_df
        .select(
            "txid",
            "fee_sat",
            "fee_rate_sat_vbyte",
            "virtual_size_vbytes",
            "received_at"
        )
        .orderBy(col("fee_rate_sat_vbyte").desc())
        .limit(5)
        .withColumn("batch_id", lit(batch_id))
        .withColumn("processed_at", current_timestamp())
    )

    top_transactions.show(truncate=False)

    # Write top transactions to Elasticsearch
    (
        top_transactions.write
        .format("org.elasticsearch.spark.sql")
        .option("es.mapping.id", "txid")
        .mode("append")
        .save(TOP_INDEX)
    )

    print("Batch", batch_id, "saved to Elasticsearch successfully.")

# 6. Start stream
query = (
    transactions.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .option(
        "checkpointLocation",
	"/home/bigdata/Banking_Analytics/blockchain/spark/checkpoints/bitcoin_analytics_v2"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("Bitcoin Analytics Streaming Started...")
query.awaitTermination()
