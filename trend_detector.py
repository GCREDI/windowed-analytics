"""
Detect engagement trends using sliding windows.
Window: 10 minutes, sliding every 2 minutes.
Alerts when skip rate is high or engagement drops.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    approx_count_distinct, to_timestamp,
    when, lit, round as _round
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Trend-Detector") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5") \
    .config("spark.sql.shuffle.partitions", "6") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schema
EVENT_SCHEMA = StructType() \
    .add("event_id", StringType()) \
    .add("user_id", StringType()) \
    .add("action", StringType()) \
    .add("content_id", StringType()) \
    .add("show_id", StringType()) \
    .add("device", StringType()) \
    .add("country", StringType()) \
    .add("timestamp", StringType()) \
    .add("duration_seconds", IntegerType()) \
    .add("session_id", StringType())

# Read from Kafka
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "streaming.user.interactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

events = raw \
    .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e")) \
    .select("e.*") \
    .withColumn("event_time", to_timestamp(col("timestamp"))) \
    .withColumn(
        "engagement_score",
        when(col("action") == "play", 1)
        .when(col("action") == "complete", 3)
        .when(col("action") == "like", 5)
        .when(col("action") == "share", 7)
        .when(col("action") == "skip", -1)
        .otherwise(0)
    )

print("Connected to Kafka!")

# ============================================
# SLIDING WINDOW: 10-minute window, sliding every 2 minutes
# ============================================
rolling_engagement = events \
    .withWatermark("event_time", "15 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes", "2 minutes")
    ) \
    .agg(
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
        count(when(col("action") == "skip", 1)).alias("skip_count"),
        count(when(col("action") == "play", 1)).alias("play_count"),
        count(when(col("action") == "complete", 1)).alias("complete_count"),
        count(when(col("action") == "like", 1)).alias("like_count"),
    ) \
    .withColumn(
        "skip_rate",
        _round(col("skip_count") / col("event_count") * 100, 1)
    ) \
    .withColumn(
        "events_per_minute",
        _round(col("event_count") / lit(10), 1)
    ) \
    .withColumn(
        "alert",
        when(col("skip_rate") > 20, "HIGH SKIP RATE")
        .when(col("avg_engagement") < 0.5, "LOW ENGAGEMENT")
        .when(col("events_per_minute") < 5, "LOW TRAFFIC")
        .otherwise("OK")
    )

q_trend = rolling_engagement \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("trend_detection") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/trend/") \
    .start()

print("Trend detector running (10-min sliding window, 2-min slide)")
print("Alerts: HIGH SKIP RATE (>20%), LOW ENGAGEMENT (<0.5), LOW TRAFFIC (<5/min)")
print("Press Ctrl+C to stop.\n")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping trend detector...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    print("Trend detector stopped.")
