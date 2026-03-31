"""
Real-time dashboard with tumbling windows.
3 metrics running concurrently.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    approx_count_distinct, to_timestamp,
    when, lit, round as _round
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Windowed-Dashboard") \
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
# METRIC 1: Events Per Minute by Action
# ============================================
events_per_minute = events \
    .withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("action")
    ) \
    .agg(
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
    )

# ============================================
# METRIC 2: Show Engagement Per 5 Minutes
# ============================================
show_engagement = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("show_id")
    ) \
    .agg(
        count("*").alias("total_events"),
        approx_count_distinct("user_id").alias("unique_viewers"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
        count(when(col("action") == "play", 1)).alias("plays"),
        count(when(col("action") == "complete", 1)).alias("completions"),
        count(when(col("action") == "skip", 1)).alias("skips"),
    )

# ============================================
# METRIC 3: Country Activity Per 5 Minutes
# ============================================
country_activity = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("country")
    ) \
    .agg(
        count("*").alias("events"),
        approx_count_distinct("user_id").alias("users"),
    )

# Start all 3 queries
q1 = events_per_minute.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("events_per_minute") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/dash-epm/") \
    .start()

print("Query 1 started: Events per minute by action")

q2 = show_engagement.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("show_engagement") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/dash-show/") \
    .start()

print("Query 2 started: Show engagement per 5 minutes")

q3 = country_activity.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("country_activity") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/dash-country/") \
    .start()

print("Query 3 started: Country activity per 5 minutes")

print("\nDashboard running. Press Ctrl+C to stop.\n")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping dashboard...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    print("Dashboard stopped.")
