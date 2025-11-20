#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

echo "Lanzando productor Kafka dentro del contenedor 'spark'..."

docker exec -it spark bash -lc "
  cd /workspace && \
  python3 src/streaming/kafka_producer.py
"
