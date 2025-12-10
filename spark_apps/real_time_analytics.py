# spark_apps/real_time_analytics.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, approx_count_distinct,
    sum as spark_sum, when, min as spark_min, max as spark_max, collect_list,
    first, struct, lit, get_json_object, size, array
)
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType, LongType, IntegerType
)

# Define schemas
location_schema = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("ip", StringType())
])

user_event_schema = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", StringType()),
    StructField("event_type", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("price", FloatType()),
    StructField("timestamp", LongType()),
    StructField("session_id", StringType()),
    StructField("device_type", StringType()),
    StructField("os", StringType()),
    StructField("browser", StringType()),
    StructField("location", location_schema),
    StructField("url", StringType()),
    StructField("referrer", StringType()),
    StructField("user_agent", StringType()),
    StructField("quantity", IntegerType())
])

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("EcommerceRealtimeAnalytics") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "user_events") \
    .option("startingOffsets", "earliest") \
    .load()

# Parse JSON and convert timestamp from milliseconds to timestamp
events_df = df.select(
    from_json(col("value").cast("string"), user_event_schema).alias("data")
).select("data.*") \
    .withColumn("timestamp", (col("timestamp") / 1000).cast("timestamp"))

# 1. Real-time Aggregations - Windowed Analytics (with smaller window for faster results)
windowed_metrics = events_df \
    .withWatermark("timestamp", "5 minutes") \
    .groupBy(
        window(col("timestamp"), "1 minute", "10 seconds"),
        "category"
    ) \
    .agg(
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        approx_count_distinct("session_id").alias("active_sessions"),
        spark_sum(when(col("event_type") == "ADD_TO_CART", 1).otherwise(0)).alias("add_to_carts")
    )

# 2. Sessionization - User Journey Analysis
sessions = events_df \
    .withWatermark("timestamp", "30 minutes") \
    .groupBy("session_id") \
    .agg(
        spark_min("timestamp").alias("session_start"),
        spark_max("timestamp").alias("session_end"),
        collect_list(struct("event_type", "product_id", "timestamp")).alias("events"),
        first("user_id").alias("user_id"),
        first("device_type").alias("device_type")
    ) \
    .withColumn("session_duration", 
               (col("session_end").cast("long") - col("session_start").cast("long")))

# 3. Fraud Detection - Suspicious Activity
suspicious_activity = events_df \
    .withWatermark("timestamp", "5 minutes") \
    .groupBy(
        window(col("timestamp"), "2 minutes", "1 minute"),
        "user_id",
        col("location.ip").alias("ip_address")
    ) \
    .agg(
        count("*").alias("events_in_window"),
        approx_count_distinct("product_id").alias("unique_products_viewed")
    ) \
    .filter(col("events_in_window") > 50)  # Too many events in short time

# Write outputs
# To PostgreSQL for dashboards
def write_metrics_to_postgres(batch_df, batch_id):
    batch_count = batch_df.count()
    print(f"[INFO] Processing metrics batch {batch_id} with {batch_count} rows")
    
    if batch_count > 0:
        flattened_df = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "category",
            "event_count",
            col("unique_users").alias("unique_users"),
            col("active_sessions").alias("active_sessions"),
            col("add_to_carts").alias("adds_to_cart")
        )
        
        try:
            flattened_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://postgres:5432/analytics") \
                .option("dbtable", "real_time_metrics") \
                .option("user", "spark") \
                .option("password", "spark123") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("[INFO] Successfully wrote metrics to PostgreSQL")
        except Exception as e:
            print(f"[ERROR] Failed to write metrics: {e}")

def write_sessions_to_postgres(batch_df, batch_id):
    batch_count = batch_df.count()
    print(f"[INFO] Processing sessions batch {batch_id} with {batch_count} rows")
    
    if batch_count > 0:
        output_df = batch_df.select(
            "session_id",
            "user_id",
            "session_start",
            "session_end",
            col("session_duration").cast("integer").alias("session_duration_seconds"),
            "device_type",
            size("events").alias("events_count")
        )
        
        try:
            output_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://postgres:5432/analytics") \
                .option("dbtable", "user_sessions") \
                .option("user", "spark") \
                .option("password", "spark123") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("[INFO] Successfully wrote sessions to PostgreSQL")
        except Exception as e:
            print(f"[ERROR] Failed to write sessions: {e}")

def write_fraud_to_postgres(batch_df, batch_id):
    batch_count = batch_df.count()
    print(f"[INFO] Processing fraud batch {batch_id} with {batch_count} rows")
    
    if batch_count > 0:
        fraud_df = batch_df.select(
            col("window.start").alias("detection_time"),
            "user_id",
            "ip_address",
            "events_in_window",
            "unique_products_viewed"
        )
        
        try:
            fraud_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://postgres:5432/analytics") \
                .option("dbtable", "fraud_alerts") \
                .option("user", "spark") \
                .option("password", "spark123") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("[INFO] Successfully wrote fraud alerts to PostgreSQL")
        except Exception as e:
            print(f"[ERROR] Failed to write fraud alerts: {e}")

# 4. Product Analytics - Top Products by Category
product_analytics = events_df \
    .withWatermark("timestamp", "5 minutes") \
    .groupBy(
        window(col("timestamp"), "2 minutes", "30 seconds"),
        "category",
        "product_id",
        "product_name"
    ) \
    .agg(
        count("*").alias("view_count"),
        approx_count_distinct("user_id").alias("unique_viewers"),
        spark_sum(when(col("event_type") == "ADD_TO_CART", 1).otherwise(0)).alias("cart_adds"),
        spark_sum(when(col("event_type") == "ADD_TO_CART", col("price") * col("quantity")).otherwise(0)).alias("potential_revenue")
    )

def write_products_to_postgres(batch_df, batch_id):
    batch_count = batch_df.count()
    print(f"[INFO] Processing product analytics batch {batch_id} with {batch_count} rows")
    
    if batch_count > 0:
        products_df = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "category",
            "product_id",
            "product_name",
            "view_count",
            "unique_viewers",
            "cart_adds",
            col("potential_revenue").cast("decimal(10,2)").alias("potential_revenue")
        )
        
        try:
            products_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://postgres:5432/analytics") \
                .option("dbtable", "product_analytics") \
                .option("user", "spark") \
                .option("password", "spark123") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            print("[INFO] Successfully wrote product analytics to PostgreSQL")
        except Exception as e:
            print(f"[ERROR] Failed to write product analytics: {e}")

# Start all streaming queries
print("[INFO] ===== Starting All 4 Streaming Jobs =====")

query1 = windowed_metrics.writeStream \
    .foreachBatch(write_metrics_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", "/opt/spark/work-dir/checkpoints/metrics") \
    .trigger(processingTime='10 seconds') \
    .start()
print("[INFO] ✓ Query 1: Windowed Metrics - STARTED")

query2 = sessions.writeStream \
    .foreachBatch(write_sessions_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", "/opt/spark/work-dir/checkpoints/sessions") \
    .trigger(processingTime='30 seconds') \
    .start()
print("[INFO] ✓ Query 2: User Sessions - STARTED")

query3 = suspicious_activity.writeStream \
    .foreachBatch(write_fraud_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", "/opt/spark/work-dir/checkpoints/fraud") \
    .trigger(processingTime='15 seconds') \
    .start()
print("[INFO] ✓ Query 3: Fraud Detection - STARTED")

query4 = product_analytics.writeStream \
    .foreachBatch(write_products_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", "/opt/spark/work-dir/checkpoints/products") \
    .trigger(processingTime='20 seconds') \
    .start()
print("[INFO] ✓ Query 4: Product Analytics - STARTED")

print("[INFO] ===== All 4 Streaming Jobs Are Active! =====")
query1.awaitTermination()
