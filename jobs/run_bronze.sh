#!/bin/bash
set -e

echo "[Bronze] Preparing Ivy cache..."
mkdir -p /home/spark/.ivy2/cache
chmod -R 777 /home/spark/.ivy2

echo "[Bronze] Starting spark-submit..."
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=admin12345 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /opt/spark/jobs/spark_pipeline_bronze.py
