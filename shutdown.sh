#!/usr/bin/env bash
cd "$(dirname "$0")"

echo "Deteniendo servicios Docker..."
echo "Borrando volúmenes..."
docker compose down -v

# Limpieza Ivy local en caso de haber sido creado (no afecta al contenedor spark)
if [[ -d "/tmp/.ivy2" ]]; then
    echo "Borrando caché Ivy temporal..."
    rm -rf /tmp/.ivy2 2>/dev/null || true
fi

echo "Entorno Docker detenido correctamente."