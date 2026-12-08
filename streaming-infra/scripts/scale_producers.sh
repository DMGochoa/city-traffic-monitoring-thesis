#!/bin/bash

# Script para escalar el número de productores en el sistema
# Uso: ./scale_producers.sh <numero_de_producers>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [ -z "$1" ]; then
    echo "Error: Debe proporcionar el número de producers"
    echo "Uso: $0 <numero_de_producers>"
    echo "Ejemplo: $0 3"
    exit 1
fi

NUM_PRODUCERS=$1

# Validar que el número sea válido
if ! [[ "$NUM_PRODUCERS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: El número de producers debe ser un entero positivo"
    exit 1
fi

echo "======================================"
echo "Escalando sistema a $NUM_PRODUCERS producer(s)"
echo "======================================"

# Detener y eliminar todos los producers existentes
echo "Deteniendo producers existentes..."
docker ps -a --filter "name=producer" -q | xargs -r docker stop 2>/dev/null
docker ps -a --filter "name=producer" -q | xargs -r docker rm 2>/dev/null

# Iniciar los nuevos producers con configuración individualizada
echo "Iniciando $NUM_PRODUCERS producer(s)..."

for i in $(seq 1 $NUM_PRODUCERS); do
    echo "  Iniciando producer instancia $i de $NUM_PRODUCERS..."
    
    # Ejecutar docker run directamente con las variables de entorno necesarias
    docker run -d \
        --name producer_$i \
        --network processingmodule_default \
        -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
        -e TOTAL_CONSUMERS=${TOTAL_CONSUMERS:-1} \
        -e NUM_PRODUCERS=$NUM_PRODUCERS \
        -e PRODUCER_INSTANCE=$i \
        -e PRODUCER_PROFILE=${PRODUCER_PROFILE:-C} \
        -e EXPERIMENT_ID=${EXPERIMENT_ID:-} \
        -v "$PROJECT_ROOT/src:/app/src:ro" \
        -v "$PROJECT_ROOT/config:/app/config:ro" \
        -v "$PROJECT_ROOT/data/results:/tmp:rw" \
        --user "0:0" \
        processingmodule_producer:latest

    if [ $? -ne 0 ]; then
        echo "Error al iniciar producer_$i"
        echo "Intentando construir la imagen primero..."
        docker compose -f "$PROJECT_ROOT/docker-compose.yml" build producer
        docker run -d \
            --name producer_$i \
            --network processingmodule_default \
            -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
            -e TOTAL_CONSUMERS=${TOTAL_CONSUMERS:-1} \
            -e NUM_PRODUCERS=$NUM_PRODUCERS \
            -e PRODUCER_INSTANCE=$i \
            -e PRODUCER_PROFILE=${PRODUCER_PROFILE:-C} \
            -e EXPERIMENT_ID=${EXPERIMENT_ID:-} \
            -v "$PROJECT_ROOT/src:/app/src:ro" \
            -v "$PROJECT_ROOT/config:/app/config:ro" \
            -v "$PROJECT_ROOT/data/results:/tmp:rw" \
            --user "0:0" \
            processingmodule_producer:latest
    fi
    
    # Pequeña pausa entre inicios
    sleep 1
done

echo ""
echo "======================================"
echo "Escalado completado"
echo "======================================"
echo "Producers activos:"
docker ps --filter "name=producer" --format "table {{.Names}}\t{{.Status}}\t{{.Image}}"

echo ""
echo "Para ver los logs de todos los producers:"
echo "  docker logs -f producer_1"
echo "  docker logs -f producer_2"
echo "  docker logs -f producer_3"
echo ""
echo "O para ver logs combinados:"
echo "  docker logs producer_1 & docker logs producer_2 & docker logs producer_3"
