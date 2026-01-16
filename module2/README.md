# Module 2: Exactly-Once Processing Demo

This module provides hands-on demonstrations of exactly-once semantics in streaming pipelines using Kafka, Spark Structured Streaming, and Apache Hudi.

## Learning Objectives

- Implement exactly-once semantics at the producer layer using Kafka transactions
- Configure Spark Structured Streaming with checkpointing for fault tolerance
- Use Apache Hudi's upsert capability for sink-level deduplication
- Understand the three-layer coordination required for end-to-end exactly-once

## Contents

| File | Description |
|------|-------------|
| `exactly_once_demo.py` | **Standalone demo** - No external dependencies required |
| `kafka_producer.py` | Transactional Kafka producer with idempotence |
| `spark_streaming.py` | Spark Structured Streaming with checkpointing |
| `validate_results.py` | Query results to verify zero duplicates |
| `docker-compose.yml` | Full stack: Kafka, Spark, MinIO, Hudi |
| `setup.sh` | Infrastructure setup script |
| `M2-V3.html` | Technical visualization |

## Quick Start (Standalone Demo)

For a quick demonstration without setting up infrastructure:

```bash
# Run the standalone demo
python exactly_once_demo.py
```

This simulates the three-layer exactly-once coordination and shows how failures are handled at each layer.

## Full Stack Demo

### Prerequisites

- Docker and Docker Compose
- Python 3.8+
- 8GB+ RAM available for containers

### Setup

1. **Start the infrastructure:**
   ```bash
   docker-compose up -d
   ```

2. **Run the setup script:**
   ```bash
   chmod +x setup.sh
   ./setup.sh
   ```

3. **Install Python dependencies:**
   ```bash
   pip install confluent-kafka pyspark duckdb
   ```

### Running the Demo

1. **Start the Kafka producer:**
   ```bash
   python kafka_producer.py --orders 1000 --inject-failures
   ```

2. **Start the Spark streaming job:**
   ```bash
   spark-submit --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.14.0 spark_streaming.py
   ```

3. **Validate results:**
   ```bash
   python validate_results.py
   ```

### Clean Up

```bash
docker-compose down -v
```

## Three-Layer Exactly-Once Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 1: KAFKA PRODUCER                                        │
├─────────────────────────────────────────────────────────────────┤
│  enable.idempotence = true                                      │
│  transactional.id   = "orders-producer-1"                       │
│  acks               = "all"                                     │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 2: SPARK STREAMING                                       │
├─────────────────────────────────────────────────────────────────┤
│  checkpointLocation = "s3://bucket/checkpoints"                 │
│  trigger            = ProcessingTime("30 seconds")              │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 3: HUDI SINK                                             │
├─────────────────────────────────────────────────────────────────┤
│  recordkey.field    = "order_id"                                │
│  precombine.field   = "event_timestamp"                         │
│  operation          = "upsert"                                  │
└─────────────────────────────────────────────────────────────────┘
```

## Key Configuration Values

### Kafka Producer (exactly-once)

```python
PRODUCER_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'enable.idempotence': True,      # Prevents duplicates on retry
    'transactional.id': 'orders-producer-1',  # Enables transactions
    'acks': 'all',                   # Wait for all replicas
}
```

### Spark Streaming (fault tolerance)

```python
CHECKPOINT_LOCATION = "s3a://demo-bucket/checkpoints/orders"
TRIGGER_INTERVAL = "30 seconds"
KAFKA_OPTIONS = {
    'kafka.isolation.level': 'read_committed',  # Only read committed transactions
}
```

### Hudi Sink (deduplication)

```python
HUDI_OPTIONS = {
    'hoodie.datasource.write.recordkey.field': 'order_id',
    'hoodie.datasource.write.precombine.field': 'event_timestamp',
    'hoodie.datasource.write.operation': 'upsert',
}
```

## Environment Variables

Copy `.env.example` to `.env` to customize credentials:

```bash
cp ../.env.example .env
```

Available variables:
- `MINIO_ROOT_USER` - MinIO access key (default: minioadmin)
- `MINIO_ROOT_PASSWORD` - MinIO secret key (default: minioadmin)

## Service URLs

When running the full stack:

| Service | URL | Description |
|---------|-----|-------------|
| Kafka | localhost:9092 | Broker |
| MinIO Console | http://localhost:9001 | S3-compatible storage UI |
| Spark Master UI | http://localhost:8080 | Spark cluster dashboard |
| Spark Application UI | http://localhost:4040 | Running job details |

## Expected Output

After running the demo with 1000 orders and failure injection:

```
┌──────────────────┬──────────────────┐
│  total_records   │  unique_orders   │
├──────────────────┼──────────────────┤
│      1000        │      1000        │
└──────────────────┴──────────────────┘

✅ VALIDATION PASSED: EXACTLY-ONCE GUARANTEES CONFIRMED
```
