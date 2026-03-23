import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, lit, when
from pyspark.sql.types import StructType, StructField, StringType, MapType

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "game_events")
DATA_LAKE_PATH = os.getenv("DATA_LAKE_PATH", "/app/data_lake/events")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/app/data_lake/checkpoints/game_events")

spark = SparkSession.builder \
    .appName("GameTelemetryStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("player_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("platform", StringType(), True),
    StructField("version", StringType(), True),
    StructField("event_data", MapType(StringType(), StringType()), True)
])

print("Starting streaming job from Kafka topic:", KAFKA_TOPIC)

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

enriched_df = parsed_df.withColumn("processed_at", current_timestamp()) \
    .withColumn("date", col("timestamp").substr(1, 10)) \
    .withColumn("is_purchase_event", when(col("event_type") == "purchase", True).otherwise(False))

# Calculate mock session minutes for match_end just to show derived columns
enriched_df = enriched_df.withColumn(
    "session_minutes",
    when(col("event_type") == "match_end", lit(15)).otherwise(lit(0))
)

query = enriched_df.writeStream \
    .format("parquet") \
    .option("path", DATA_LAKE_PATH) \
    .option("checkpointLocation", CHECKPOINT_PATH) \
    .partitionBy("date", "event_type") \
    .outputMode("append") \
    .start()

query.awaitTermination()
