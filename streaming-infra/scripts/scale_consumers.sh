#!/bin/bash

# Script para escalar el número de consumidores

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [ -z "$1" ]; then
    echo "Error: Debe proporcionar el número de consumers"
    echo "Uso: $0 <numero_de_consumers>"
    echo "Ejemplo: $0 3"
    exit 1
fi

NUM_CONSUMERS=$1

# Validar que el número sea válido
if ! [[ "$NUM_CONSUMERS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: El número de consumers debe ser un entero positivo"
    exit 1
fi

echo "======================================"
echo "Escalando sistema a $NUM_CONSUMERS consumer(s)"
echo "======================================"

# Asegurar permisos en directorios
sudo chmod -R 777 "$PROJECT_ROOT/data" 2>/dev/null || true

# Detener y eliminar todos los consumers existentes
echo "Deteniendo consumers existentes..."
docker ps -a --filter "name=consumer" -q | xargs -r docker stop 2>/dev/null
docker ps -a --filter "name=consumer" -q | xargs -r docker rm 2>/dev/null

# Limpiar checkpoints para evitar conflictos
echo "Limpiando checkpoints antiguos..."
rm -rf "$PROJECT_ROOT/data/spark-checkpoint"/* 2>/dev/null || true

# Crear directorio compartido para cache de Maven/Ivy (persistente entre consumers)
mkdir -p "$PROJECT_ROOT/data/maven-cache/.m2" 2>/dev/null || true
mkdir -p "$PROJECT_ROOT/data/maven-cache/.ivy2" 2>/dev/null || true
sudo chmod -R 777 "$PROJECT_ROOT/data/maven-cache" 2>/dev/null || true

# Iniciar los nuevos consumers con configuración individualizada
echo "Iniciando $NUM_CONSUMERS consumer(s)..."

for i in $(seq 1 $NUM_CONSUMERS); do
    echo "  Iniciando consumer instancia $i de $NUM_CONSUMERS..."
    
    # Ejecutar docker run directamente con las variables de entorno necesarias
    docker run -d \
        --name consumer_$i \
        --network processingmodule_default \
        -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
        -e CONSUMER_GROUP_ID=spark-processing-group \
        -e TOTAL_CONSUMERS=$NUM_CONSUMERS \
        -e CONSUMER_INSTANCE=$i \
        -e HEAVY_PROCESSING=${HEAVY_PROCESSING:-0} \
        -e HEAVY_SLEEP_MS=${HEAVY_SLEEP_MS:-200} \
        -v "$PROJECT_ROOT/data/spark-checkpoint:/tmp/checkpoint:rw" \
        -v "$PROJECT_ROOT/data/processed:/tmp/processed:rw" \
        -v "$PROJECT_ROOT/data/results:/tmp:rw" \
        -v "$PROJECT_ROOT/data/maven-cache/.m2:/root/.m2:rw" \
        -v "$PROJECT_ROOT/data/maven-cache/.ivy2:/root/.ivy2:rw" \
        --user "0:0" \
        -p 4040 \
        processingmodule_consumer:latest

    if [ $? -ne 0 ]; then
        echo "Error al iniciar consumer_$i"
        echo "Intentando construir la imagen primero..."
        docker compose -f "$PROJECT_ROOT/docker-compose.yml" build consumer
        docker run -d \
            --name consumer_$i \
            --network processingmodule_default \
            -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
            -e CONSUMER_GROUP_ID=spark-processing-group \
            -e TOTAL_CONSUMERS=$NUM_CONSUMERS \
            -e CONSUMER_INSTANCE=$i \
            -e HEAVY_PROCESSING=${HEAVY_PROCESSING:-0} \
            -e HEAVY_SLEEP_MS=${HEAVY_SLEEP_MS:-200} \
            -v "$PROJECT_ROOT/data/spark-checkpoint:/tmp/checkpoint:rw" \
            -v "$PROJECT_ROOT/data/processed:/tmp/processed:rw" \
            -v "$PROJECT_ROOT/data/results:/tmp:rw" \
            -v "$PROJECT_ROOT/data/maven-cache/.m2:/root/.m2:rw" \
            -v "$PROJECT_ROOT/data/maven-cache/.ivy2:/root/.ivy2:rw" \
            --user "0:0" \
            -p 4040 \
            processingmodule_consumer:latest
    fi
    
    # Pequeña pausa entre inicios
    sleep 2
done

# Esperar a que los servicios estén disponibles
echo "Esperando a que los consumers estén listos (10 segundos)..."
sleep 10

echo ""
echo "======================================"
echo "Escalado completado"
echo "======================================"
echo "Consumers activos:"
docker ps --filter "name=consumer" --format "table {{.Names}}\t{{.Status}}\t{{.Image}}"

echo ""
echo "Para ver los logs de los consumers:"
for i in $(seq 1 $NUM_CONSUMERS); do
    echo "  docker logs -f consumer_$i"
done

echo ""
echo "Escalado completado. El sistema está ejecutándose con $NUM_CONSUMERS consumidores"
