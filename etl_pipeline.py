"""
StreamPulse Real-Time ETL Pipeline (PySpark 3.5.5)
Kafka -> Parse -> Validate -> Enrich -> Window -> Multi-Sink
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, when, lit, current_timestamp,
    window, count, avg, sum as _sum, min as _min, max as _max,
    approx_count_distinct, hour, dayofweek, unix_timestamp, to_json, struct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
import time

# ============================================
# 1. CREAR LA SESION DE SPARK
# ============================================
spark = SparkSession.builder \
    .appName("StreamPulse-ETL") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5") \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.sql.shuffle.partitions", "6") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark session created successfully!")

# ============================================
# 2. DEFINIR EL SCHEMA DE LOS EVENTOS
# ============================================
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("action", StringType(), True),
    StructField("content_id", StringType(), True),
    StructField("show_id", StringType(), True),
    StructField("device", StringType(), True),
    StructField("country", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("duration_seconds", IntegerType(), True),
    StructField("session_id", StringType(), True),
])

VALID_ACTIONS = ['play', 'pause', 'complete', 'skip', 'like', 'share']

# ============================================
# 3. LEER DE KAFKA
# ============================================
print("Connecting to Kafka...")

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "streaming.user.interactions") \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", 50000) \
    .option("failOnDataLoss", "false") \
    .load()

print("Connected to Kafka!")

# ============================================
# 4. PARSEAR JSON
# ============================================
parsed = raw \
    .select(
        col("key").cast("string").alias("kafka_key"),
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        col("timestamp").alias("kafka_ts"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
    ) \
    .select(
        "kafka_key", "event.*",
        "kafka_ts", "kafka_partition", "kafka_offset"
    )

# ============================================
# 5. VALIDAR
# ============================================
validated = parsed \
    .withColumn("event_time", to_timestamp(col("timestamp"))) \
    .withColumn(
        "is_valid",
        (col("user_id").isNotNull()) &
        (col("action").isin(VALID_ACTIONS)) &
        (col("event_time").isNotNull()) &
        (col("content_id").isNotNull())
    )

valid_events = validated.filter(col("is_valid") == True)
invalid_events = validated.filter(col("is_valid") == False)

# ============================================
# 6. DEAD LETTER
# ============================================
dead_letter_query = invalid_events \
    .select(
        col("kafka_key").alias("key"),
        to_json(struct("*")).alias("value")
    ) \
    .writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "streaming.user.dead-letter") \
    .option("checkpointLocation", "./checkpoints/etl-dead-letter/") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Dead letter sink started")

# ============================================
# 7. ENRIQUECER
# ============================================
enriched = valid_events \
    .withColumn(
        "engagement_score",
        when(col("action") == "play", 1)
        .when(col("action") == "pause", 0)
        .when(col("action") == "complete", 3)
        .when(col("action") == "like", 5)
        .when(col("action") == "share", 7)
        .when(col("action") == "skip", -1)
        .otherwise(0)
    ) \
    .withColumn(
        "device_category",
        when(col("device").isin("mobile-ios", "mobile-android"), "mobile")
        .when(col("device") == "web", "web")
        .when(col("device").isin("smart-tv", "tv"), "tv")
        .otherwise("other")
    ) \
    .withColumn("hour_of_day", hour(col("event_time"))) \
    .withColumn("day_of_week", dayofweek(col("event_time"))) \
    .withColumn("processing_time", current_timestamp()) \
    .withColumn(
        "lateness_seconds",
        unix_timestamp(current_timestamp()) - unix_timestamp(col("event_time"))
    ) \
    .withColumn(
        "is_peak_hour",
        (hour(col("event_time")).between(18, 23))
    ) \
    .drop("is_valid")

# ============================================
# 8. SINK 1: DATA LAKE (Parquet)
# ============================================
lake_query = enriched \
    .withColumn("event_date", col("event_time").cast("date")) \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "./output/lake/enriched-events/") \
    .option("checkpointLocation", "./checkpoints/etl-lake/") \
    .trigger(processingTime="1 minute") \
    .partitionBy("event_date", "country") \
    .start()

print("Data Lake sink started (Parquet, 1-minute trigger)")

# ============================================
# 9. SINK 2: METRICAS POR VENTANA
# ============================================
windowed_metrics = enriched \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("action"),
        col("device_category")
    ) \
    .agg(
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        avg("engagement_score").alias("avg_engagement"),
        _sum("engagement_score").alias("total_engagement"),
        avg("duration_seconds").alias("avg_duration"),
        approx_count_distinct("content_id").alias("unique_content"),
    )

metrics_query = windowed_metrics \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="30 seconds") \
    .start()

print("Metrics sink started (console, 30-second trigger)")

# ============================================
# 10. SINK 3: ENGAGEMENT POR SHOW
# ============================================
show_engagement = enriched \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("show_id")
    ) \
    .agg(
        count("*").alias("total_events"),
        approx_count_distinct("user_id").alias("unique_viewers"),
        _sum("engagement_score").alias("engagement_total"),
        count(when(col("action") == "complete", 1)).alias("completions"),
        count(when(col("action") == "skip", 1)).alias("skips"),
    ) \
    .withColumn(
        "completion_rate",
        col("completions") / (col("completions") + col("skips"))
    )

show_query = show_engagement \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .queryName("show_engagement") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "./checkpoints/etl-show/") \
    .start()

print("Show engagement sink started")

# ============================================
# 11. MONITORIZACION
# ============================================
print()
print("=" * 60)
print("  ALL SINKS STARTED - Pipeline is running!")
print("  Press Ctrl+C to stop")
print("=" * 60)
print()


def monitor_queries(duration=300):
    """Monitor all active streaming queries."""
    start = time.time()

    while time.time() - start < duration:
        print(f'\n{"="*60}')
        print(f'PIPELINE STATUS -- {time.strftime("%H:%M:%S")}')
        print(f'{"="*60}')

        for query in spark.streams.active:
            status = query.status
            name = query.name or str(query.id)[:8]

            is_active = 'ACTIVE' if status.get('isDataAvailable') else 'IDLE'

            print(f'\n  [{is_active}] Query: {name}')
            print(f'     Status: {status.get("message", "N/A")}')

            if query.recentProgress:
                latest = query.recentProgress[-1]
                print(f'     Input rows: {latest.get("numInputRows", 0)}')
                rows_sec = latest.get("processedRowsPerSecond", 0)
                print(f'     Rows/sec: {rows_sec:.0f}')
                print(f'     Batch: {latest.get("batchId", "N/A")}')

        time.sleep(15)


try:
    monitor_queries(300)
except KeyboardInterrupt:
    print("\nStopping pipeline...")

for query in spark.streams.active:
    query.stop()

spark.stop()
print("Pipeline stopped.")
