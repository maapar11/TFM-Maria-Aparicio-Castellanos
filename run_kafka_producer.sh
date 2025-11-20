#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

echo "Lanzando productor Kafka dentro del contenedor 'spark'..."

docker exec -it spark bash -lc "
  cd /workspace

  # Crear entorno virtual si no existe
  if [ ! -d .venv ]; then
      echo 'No existe .venv — Creándolo dentro del contenedor Spark...'
      python3 -m venv .venv
      source .venv/bin/activate
      echo 'Instalando dependencias (requirements.txt)...'
      pip install -r requirements.txt
      echo 'Entorno .venv instalado correctamente.'
  else
      echo 'Entorno .venv ya existe.'
      source .venv/bin/activate
  fi

  echo 'Ejecutando kafka_producer.py...'
  python src/streaming/kafka_producer.py
"