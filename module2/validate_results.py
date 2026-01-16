#!/usr/bin/env python3
"""
Validate Exactly-Once Results
Queries the Hudi table to verify zero duplicates

Run: python validate_results.py
"""

import os

def validate_with_duckdb():
    """Query parquet files with DuckDB (lightweight, no Spark needed)"""
    try:
        import duckdb
    except ImportError:
        print("Installing duckdb...")
        os.system("pip install duckdb")
        import duckdb
    
    # Path to Hudi/Parquet files (adjust based on your setup)
    # For local demo:
    data_path = "/tmp/output/orders_validated/*.parquet"
    # For MinIO/S3:
    # data_path = "s3://demo-bucket/hudi/orders_validated/*.parquet"
    
    print("=" * 60)
    print("  📊 VALIDATING EXACTLY-ONCE RESULTS")
    print("=" * 60)
    print()
    
    conn = duckdb.connect()
    
    # Check if files exist
    try:
        result = conn.execute(f"""
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT order_id) as unique_orders
            FROM read_parquet('{data_path}')
        """).fetchone()
        
        total_records, unique_orders = result
        duplicates = total_records - unique_orders
        
        print("  SQL Query:")
        print("  SELECT COUNT(*) AS total_records,")
        print("         COUNT(DISTINCT order_id) AS unique_orders")
        print("  FROM orders_validated;")
        print()
        print("  ┌──────────────────┬──────────────────┐")
        print("  │  total_records   │  unique_orders   │")
        print("  ├──────────────────┼──────────────────┤")
        print(f"  │      {total_records:5d}        │      {unique_orders:5d}        │")
        print("  └──────────────────┴──────────────────┘")
        print()
        
        if duplicates == 0:
            print("  ✅ VALIDATION PASSED: Zero duplicates!")
        else:
            print(f"  ❌ VALIDATION FAILED: {duplicates} duplicates found")
            
    except Exception as e:
        print(f"  ⚠️  Could not read data: {e}")
        print()
        print("  Make sure the Spark streaming job has written data.")
        print(f"  Expected path: {data_path}")
    
    print()
    print("=" * 60)


def validate_with_spark():
    """Query using PySpark (if available)"""
    try:
        from pyspark.sql import SparkSession
        
        spark = SparkSession.builder \
            .appName("ValidateResults") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Read Hudi table
        df = spark.read \
            .format("hudi") \
            .load("s3a://demo-bucket/hudi/orders_validated")
        
        total = df.count()
        unique = df.select("order_id").distinct().count()
        
        print(f"Total records:  {total}")
        print(f"Unique orders:  {unique}")
        print(f"Duplicates:     {total - unique}")
        
        spark.stop()
        
    except ImportError:
        print("PySpark not available, use DuckDB validation instead")


if __name__ == '__main__':
    validate_with_duckdb()
