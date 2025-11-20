#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

echo "Lanzando productor Kafka dentro del contenedor 'spark'..."

docker exec -it spark bash -lc "
  cd /workspace && \
  source .venv/bin/activate && \
  python src/streaming/kafka_producer.py
"
