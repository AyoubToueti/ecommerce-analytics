#!/bin/bash
mkdir -p /home/spark/.ivy2/cache
chown -R spark:spark /home/spark/.ivy2
sleep 20
su spark -c "/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \
  --conf spark.sql.streaming.schemaInference=true \
  --conf spark.jars.ivy=/home/spark/.ivy2 \
  /opt/spark-apps/real_time_analytics.py"