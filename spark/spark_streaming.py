from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# ✅ Kafka → JSON Schema
schema = StructType([
    StructField("name", StringType()),
    StructField("symbol", StringType()),
    StructField("price", StringType()),
    StructField("market_cap", StringType()),
    StructField("volume", StringType()),
    StructField("timestamp", DoubleType())
])

# ✅ Spark Session (spark-submit already downloads kafka + postgres jars)
spark = (
    SparkSession.builder
        .appName("CryptoStreamingETL")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
)

# ✅ IMPORTANT:
# Inside Docker, Kafka is NOT localhost
# It is the kafka container inside kafka_default network
KAFKA_BOOTSTRAP = "kafka:9092"

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "crypto_topic")
    .option("startingOffsets", "latest")
    .load()
)

json_df = (
    df.selectExpr("CAST(value AS STRING) as json_str")
      .select(from_json(col("json_str"), schema).alias("data"))
      .select("data.*") 
)

clean_df = (
    json_df
    .withColumn("price_num", regexp_replace(col("price"), "[$,]", "").cast("double"))
    .withColumn("market_cap_num", regexp_replace(col("market_cap"), "[$,]", "").cast("double"))
    .withColumn("volume_num", regexp_replace(col("volume"), "[$,]", "").cast("double"))
)

# ✅ Postgres inside Docker → MUST NOT use localhost
jdbc_url = "jdbc:postgresql://postgres:5432/cryptodb"

properties = {
    "user": "postgres",
    "password": "password",
    "driver": "org.postgresql.Driver",
}

# ✅ foreachBatch is the correct streaming → Postgres method
def save_to_postgres(batch_df, batch_id):
    (
        batch_df
        .select("name", "symbol", "price_num", "market_cap_num", "volume_num", "timestamp")
        .write
        .jdbc(
            url=jdbc_url,
            table="crypto_prices",
            mode="append",
            properties=properties
        )
    )

query = (
    clean_df.writeStream
    .foreachBatch(save_to_postgres)
    .outputMode("append")       # ✅ MUST be append for JDBC
    .option("checkpointLocation", "/opt/spark/checkpoints/crypto_ckpt")
    .start()
)

query.awaitTermination()
