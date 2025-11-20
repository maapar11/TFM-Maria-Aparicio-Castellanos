#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

echo "Lanzando Spark Streaming dentro del contenedor 'spark'..."

docker exec -it spark bash -lc '
  set -e
  cd /workspace

  echo "Preparando directorio Ivy en /tmp/.ivy2..."
  mkdir -p /tmp/.ivy2

  echo "Lanzando spark-submit con conector Kafka..."
  /opt/spark/bin/spark-submit \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.commons:commons-pool2:2.12.0 \
    src/streaming/spark_streaming_transactions.py
'

