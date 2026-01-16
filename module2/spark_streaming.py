#!/usr/bin/env python3
"""
Spark Structured Streaming - Exactly-Once Demo
Module 2 Video 3 - Screen Share Demo

This streaming job demonstrates exactly-once semantics with:
- checkpointLocation for recovery
- ProcessingTime trigger
- Hudi sink with upsert

Run: spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.14.0 spark_streaming.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
import os

# ============================================================
# LOCKED CONFIGURATION VALUES (from script)
# ============================================================

# Spark Checkpoint Configuration
CHECKPOINT_LOCATION = "s3a://demo-bucket/checkpoints/orders"  # Or local: "/tmp/checkpoints/orders"
TRIGGER_INTERVAL = "30 seconds"  # ProcessingTime("30 seconds")

# Hudi Configuration
HUDI_OPTIONS = {
    'hoodie.table.name': 'orders_validated',
    'hoodie.datasource.write.recordkey.field': 'order_id',  # CRITICAL: Primary key
    'hoodie.datasource.write.precombine.field': 'event_timestamp',  # CRITICAL: Conflict resolution
    'hoodie.datasource.write.operation': 'upsert',  # CRITICAL: Insert OR update
    'hoodie.datasource.write.table.type': 'COPY_ON_WRITE',
    'hoodie.upsert.shuffle.parallelism': '2',
    'hoodie.insert.shuffle.parallelism': '2',
}

# Kafka Configuration
KAFKA_OPTIONS = {
    'kafka.bootstrap.servers': 'kafka:29092',
    'subscribe': 'orders-raw',
    'startingOffsets': 'earliest',
    'kafka.isolation.level': 'read_committed',  # Only read committed transactions
}

# ============================================================
# Schema Definition
# ============================================================
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("source", StringType(), True),
])

# ============================================================
# Streaming Job
# ============================================================
def create_spark_session():
    """Create Spark session with Hudi and Kafka packages"""
    return (SparkSession.builder
        .appName("ExactlyOnceOrderProcessor")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        # S3/MinIO config
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate())

def process_orders():
    """Main streaming job with exactly-once semantics"""
    
    print("=" * 60)
    print("🔄 SPARK STRUCTURED STREAMING - EXACTLY-ONCE DEMO")
    print("=" * 60)
    print()
    print("Configuration:")
    print(f"  checkpointLocation = {CHECKPOINT_LOCATION}")
    print(f"  trigger            = ProcessingTime({TRIGGER_INTERVAL})")
    print(f"  recordkey.field    = {HUDI_OPTIONS['hoodie.datasource.write.recordkey.field']}")
    print(f"  precombine.field   = {HUDI_OPTIONS['hoodie.datasource.write.precombine.field']}")
    print(f"  operation          = {HUDI_OPTIONS['hoodie.datasource.write.operation']}")
    print("-" * 60)
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Read from Kafka
    kafka_df = (spark
        .readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .load())
    
    # Parse JSON and transform
    orders_df = (kafka_df
        .selectExpr("CAST(value AS STRING) as json_string")
        .select(from_json(col("json_string"), ORDER_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("processed_at", current_timestamp())
        .withColumn("total_amount", col("quantity") * col("unit_price")))
    
    # Write to Hudi with exactly-once guarantees
    query = (orders_df
        .writeStream
        .format("hudi")
        .options(**HUDI_OPTIONS)
        .option("path", "s3a://demo-bucket/hudi/orders_validated")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .outputMode("append")
        .start())
    
    print("✅ Streaming job started. Processing orders with exactly-once semantics...")
    print("   Press Ctrl+C to stop")
    print()
    
    query.awaitTermination()

# ============================================================
# Alternative: Simplified Local Demo (no external dependencies)
# ============================================================
def run_local_demo():
    """
    Simplified version for demo without full Kafka/Hudi stack.
    Uses file source/sink to demonstrate checkpoint recovery.
    """
    print("=" * 60)
    print("🔄 SPARK STREAMING - LOCAL DEMO MODE")
    print("=" * 60)
    
    spark = (SparkSession.builder
        .appName("ExactlyOnceLocalDemo")
        .master("local[2]")
        .getOrCreate())
    
    spark.sparkContext.setLogLevel("WARN")
    
    # Configuration display
    checkpoint_loc = "/tmp/checkpoints/orders"
    output_path = "/tmp/output/orders_validated"
    
    print()
    print("Configuration:")
    print(f"  checkpointLocation = {checkpoint_loc}")
    print(f"  trigger            = ProcessingTime(30 seconds)")
    print("-" * 60)
    
    # Create sample data
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
    
    schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
    ])
    
    # Simulate reading from stream (using rate source for demo)
    df = (spark
        .readStream
        .format("rate")
        .option("rowsPerSecond", 10)
        .load()
        .selectExpr(
            "CONCAT('ORD-', LPAD(CAST(value AS STRING), 6, '0')) as order_id",
            "CONCAT('CUST-', CAST(FLOOR(RAND() * 9000 + 1000) AS STRING)) as customer_id",
            "CAST(FLOOR(RAND() * 5 + 1) AS INT) as quantity",
            "ROUND(RAND() * 190 + 10, 2) as unit_price",
            "timestamp as event_timestamp"
        ))
    
    # Write with checkpointing
    query = (df
        .writeStream
        .format("parquet")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_loc)
        .trigger(processingTime="10 seconds")
        .outputMode("append")
        .start())
    
    print("✅ Local streaming demo started")
    print(f"   Output: {output_path}")
    print(f"   Checkpoint: {checkpoint_loc}")
    print()
    
    # Run for 30 seconds then stop
    import time
    time.sleep(30)
    query.stop()
    
    # Show results
    print()
    print("📊 VALIDATION:")
    result_df = spark.read.parquet(output_path)
    total = result_df.count()
    unique = result_df.select("order_id").distinct().count()
    
    print(f"   Total records:  {total}")
    print(f"   Unique orders:  {unique}")
    print(f"   Duplicates:     {total - unique}")
    print()
    
    spark.stop()

if __name__ == '__main__':
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == '--local':
        run_local_demo()
    else:
        process_orders()
