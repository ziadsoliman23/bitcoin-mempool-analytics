from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Bitcoin-Kafka-Connection-Test") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "bitcoin-transaction-details") \
    .option("startingOffsets", "earliest") \
    .load()

print("Kafka connection successful!")
print("Schema:")
df.printSchema()

spark.stop()
