#!/bin/bash
# ============================================================
# M2V3 Demo Setup Script
# Run this AFTER: docker-compose up -d
# ============================================================

set -e

echo "============================================================"
echo "  🚀 EXACTLY-ONCE DEMO - SETUP SCRIPT"
echo "============================================================"
echo ""

# Wait for services to be ready
echo "⏳ Waiting for services to start..."
sleep 10

# ------------------------------------------------------------
# 1. Create Kafka Topic
# ------------------------------------------------------------
echo ""
echo "📡 Creating Kafka topic: orders-raw"
docker exec kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic orders-raw \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo "   ✓ Topic created"

# List topics to confirm
echo ""
echo "   Existing topics:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# ------------------------------------------------------------
# 2. Create MinIO Bucket
# ------------------------------------------------------------
echo ""
echo "📦 Creating MinIO bucket: demo-bucket"

# Install mc (MinIO client) in a temp container and create bucket
docker run --rm --network exactly-once-demo \
    minio/mc:latest \
    bash -c "
        mc alias set myminio http://minio:9000 \${MINIO_ROOT_USER:-minioadmin} \${MINIO_ROOT_PASSWORD:-minioadmin} && \
        mc mb myminio/demo-bucket --ignore-existing && \
        mc ls myminio/
    "

echo "   ✓ Bucket created"

# ------------------------------------------------------------
# 3. Verify Services
# ------------------------------------------------------------
echo ""
echo "🔍 Verifying services..."
echo ""

echo "   Kafka:"
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 | head -1

echo ""
echo "   MinIO: http://localhost:9001 (credentials from .env or defaults)"
echo "   Spark UI: http://localhost:8080"
echo ""

# ------------------------------------------------------------
# Done
# ------------------------------------------------------------
echo "============================================================"
echo "  ✅ SETUP COMPLETE - Ready for demo!"
echo "============================================================"
echo ""
echo "Next steps:"
echo "  1. Run producer:  python spark-apps/kafka_producer.py --orders 1000 --inject-failures"
echo "  2. Run Spark job: See spark-apps/spark_streaming.py"
echo "  3. Query results: See validate_results.py"
echo ""
