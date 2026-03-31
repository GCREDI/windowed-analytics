"""
Compare tumbling, sliding, and session windows on the same data.
Runs all 3 simultaneously.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    approx_count_distinct, to_timestamp,
    when, lit, round as _round, session_window
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Window-Comparison") \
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
print("Running all 3 window types simultaneously...\n")

# ============================================
# TUMBLING: 5-minute fixed buckets
# ============================================
tumbling_eng = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "5 minutes")) \
    .agg(
        count("*").alias("event_count"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
    )

q_tumbling = tumbling_eng.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("TUMBLING_5min") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/comp-tumbling/") \
    .start()

print("  Started: TUMBLING (5-min fixed windows)")

# ============================================
# SLIDING: 10-minute window, sliding every 2 minutes
# ============================================
sliding_eng = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "10 minutes", "2 minutes")) \
    .agg(
        count("*").alias("event_count"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
    )

q_sliding = sliding_eng.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("SLIDING_10min_2min") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/comp-sliding/") \
    .start()

print("  Started: SLIDING (10-min window, 2-min slide)")

# ============================================
# SESSION: per-user, 15-minute inactivity gap
# ============================================
session_eng = events \
    .withWatermark("event_time", "30 minutes") \
    .groupBy(
        session_window(col("event_time"), "15 minutes"),
        col("user_id")
    ) \
    .agg(
        count("*").alias("event_count"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
    )

q_session = session_eng.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("SESSION_15min_gap") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/comp-session/") \
    .start()

print("  Started: SESSION (15-min inactivity gap, per user)")

print("\nAll 3 window types running. Watch the console output.")
print("Press Ctrl+C to stop.\n")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping comparison...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    print("Comparison stopped.")
