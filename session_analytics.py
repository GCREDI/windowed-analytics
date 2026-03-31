"""
User session analysis using session windows.
A session ends after 15 minutes of inactivity.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    min as _min, max as _max, approx_count_distinct,
    to_timestamp, when, lit, round as _round,
    unix_timestamp, session_window
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Session-Analytics") \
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
# SESSION WINDOWS: 15-minute inactivity gap
# ============================================
user_sessions = events \
    .withWatermark("event_time", "30 minutes") \
    .groupBy(
        session_window(col("event_time"), "15 minutes"),
        col("user_id")
    ) \
    .agg(
        count("*").alias("events_in_session"),
        _min("event_time").alias("session_start"),
        _max("event_time").alias("session_end"),
        approx_count_distinct("content_id").alias("unique_content"),
        approx_count_distinct("show_id").alias("unique_shows"),
        _sum("engagement_score").alias("session_engagement"),
        count(when(col("action") == "play", 1)).alias("plays"),
        count(when(col("action") == "complete", 1)).alias("completions"),
        count(when(col("action") == "skip", 1)).alias("skips"),
        count(when(col("action") == "like", 1)).alias("likes"),
    ) \
    .withColumn(
        "session_duration_minutes",
        _round(
            (unix_timestamp(col("session_end")) -
             unix_timestamp(col("session_start"))) / 60,
            1
        )
    ) \
    .withColumn(
        "completion_rate",
        when(
            (col("completions") + col("skips")) > 0,
            _round(col("completions") / (col("completions") + col("skips")) * 100, 1)
        ).otherwise(lit(0))
    ) \
    .withColumn(
        "engagement_per_minute",
        when(
            col("session_duration_minutes") > 0,
            _round(col("session_engagement") / col("session_duration_minutes"), 2)
        ).otherwise(col("session_engagement"))
    )

q_sessions = user_sessions \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("user_sessions") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/sessions/") \
    .start()

print("Session analytics running (15-min inactivity gap)")
print("Press Ctrl+C to stop.\n")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping session analytics...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    print("Session analytics stopped.")
