from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("ElasticsearchConnectorTest") \
    .config("spark.es.nodes", "127.0.0.1") \
    .config("spark.es.port", "9200") \
    .config("spark.es.nodes.wan.only", "true") \
    .getOrCreate()

data = [
    (21, 16122, 2.339, 4.0, "bitcoin-mempool")
]

columns = [
    "transaction_count",
    "total_fees_sat",
    "average_fee_rate",
    "highest_fee_rate",
    "source"
]

df = spark.createDataFrame(data, columns)

df.write \
    .format("org.elasticsearch.spark.sql") \
    .mode("append") \
    .save("bitcoin-analytics")

print("SUCCESS: Spark wrote data to Elasticsearch")

spark.stop()
