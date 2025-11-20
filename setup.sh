#!/usr/bin/env bash

cd "$(dirname "$0")"


echo "Limpiamos despliegue anterior (si lo hay)"
docker compose down -v || true
echo "Levantando los servicios Docker..."
docker compose up -d
echo "Esperando a que Kafka arranque"
sleep 25

echo "Creamos topic 'transactions' en Kafka si no existe"
docker exec kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --create \
  --topic transactions \
  --partitions 1 \
  --replication-factor 1 \
  >/tmp/create_topic.log 2>&1 || true

if grep -qi "already exists" /tmp/create_topic.log 2>/dev/null; then
  echo "   (El topic 'transactions' ya existía, se reutiliza.)"
fi

echo "Comprobando topics actuales en Kafka..."
docker exec kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --list

echo "Instalando dependencias Python en el contenedor Spark"
docker exec -u root spark bash -lc '
  set -e

  if [ "$PWD" != "/workspace" ]; then
    cd /workspace
  fi

  export HOME=/root

  if ! command -v pip3 >/dev/null 2>&1; then
    apt-get update -y
    apt-get install -y python3-pip
  fi

  pip3 install --no-cache-dir -r requirements.txt
'

echo "Estado de los contenedores:"
docker compose ps

echo "Entorno Docker listo"
sleep 5

echo "Creando vistas SQL en PostgreSQL..."

docker exec -i postgres psql -U frauduser -d frauddb < sql/create_views.sql

echo "Vistas creadas correctamente."