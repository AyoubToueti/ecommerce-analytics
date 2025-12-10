#!/bin/bash

# 1. Create directories
mkdir -p data_generators postgres_data sql kafka_data

# 2. Copy the files above to their respective locations
# (You've already done this)

# 3. Start the stack
echo "Starting Docker containers..."
docker-compose up -d

# 4. Wait for services to be ready
echo "Waiting for services to start..."
sleep 15

# 5. Check if Kafka is ready
echo "Checking Kafka..."
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# 6. Run Spark locally (outside Docker)
echo "Starting Spark streaming job..."
spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    spark_apps/real_time_analytics.py &

echo "=========================================="
echo "Services running:"
echo "- Kafka: localhost:9092"
echo "- PostgreSQL: localhost:5432 (user: spark, pass: spark123)"
echo "- PGAdmin: http://localhost:5050 (admin@example.com/admin123)"
echo "- Data Generator: Running in container"
echo "=========================================="
echo "Check logs: docker-compose logs -f"