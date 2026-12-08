#!/bin/bash

# Script para ejecutar un experimento con configuración automática de productores y consumidores

# Funciones de utilidad
print_header() {
    echo "=================================================="
    echo "$1"
    echo "=================================================="
}

# Función para determinar el número de productores según la tasa máxima
get_num_producers() {
    local max_rate=$1
    if [ $max_rate -le 25000 ]; then
        echo 1
    elif [ $max_rate -le 40000 ]; then
        echo 2
    else
        echo 3
    fi
}

# Verificar argumentos
if [ $# -lt 2 ]; then
    echo "Uso: $0 <num_consumers> <max_rate>"
    echo "Ejemplo: $0 3 50000"
    echo ""
    echo "El script determinará automáticamente el número de productores necesarios:"
    echo "  - Hasta 25000 ev/s: 1 productor"
    echo "  - Hasta 40000 ev/s: 2 productores"
    echo "  - Más de 40000 ev/s: 3 productores"
    exit 1
fi

NUM_CONSUMERS=$1
MAX_RATE=$2
NUM_PRODUCERS=$(get_num_producers $MAX_RATE)

print_header "CONFIGURACIÓN DEL EXPERIMENTO"
echo "Número de consumidores: $NUM_CONSUMERS"
echo "Tasa máxima objetivo: $MAX_RATE eventos/segundo"
echo "Número de productores (auto): $NUM_PRODUCERS"
echo ""

# Confirmar antes de continuar
read -p "¿Desea continuar con esta configuración? (s/n): " confirm
if [[ ! $confirm =~ ^[Ss]$ ]]; then
    echo "Experimento cancelado"
    exit 0
fi

# Detener servicios existentes
print_header "DETENIENDO SERVICIOS EXISTENTES"
sudo docker-compose down
sleep 5

# Iniciar servicios base
print_header "INICIANDO SERVICIOS BASE"
sudo TOTAL_CONSUMERS=$NUM_CONSUMERS TOTAL_PRODUCERS=$NUM_PRODUCERS docker-compose up -d zookeeper kafka
echo "Esperando a que Kafka esté disponible..."
sleep 30

# Verificar que Kafka esté saludable
for i in {1..10}; do
    if sudo docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &>/dev/null; then
        echo "✓ Kafka está listo!"
        break
    fi
    echo "Intento $i/10: Kafka no está listo aún, esperando..."
    sleep 5
done

# Iniciar consumidores
print_header "INICIANDO $NUM_CONSUMERS CONSUMIDOR(ES)"
sudo TOTAL_CONSUMERS=$NUM_CONSUMERS TOTAL_PRODUCERS=$NUM_PRODUCERS docker-compose up -d --scale consumer=$NUM_CONSUMERS consumer
sleep 10

# Iniciar productores
print_header "INICIANDO $NUM_PRODUCERS PRODUCTOR(ES)"
sudo TOTAL_CONSUMERS=$NUM_CONSUMERS TOTAL_PRODUCERS=$NUM_PRODUCERS docker-compose up -d --scale producer=$NUM_PRODUCERS producer

# Esperar a que todos estén listos
echo "Esperando 30 segundos para que todos los servicios estén completamente listos..."
sleep 30

# Verificar estado
print_header "ESTADO DE LOS SERVICIOS"
sudo docker-compose ps

# Información de logs
echo ""
print_header "INFORMACIÓN DE LOGS"
echo "Para ver logs de los productores:"
for i in $(seq 1 $NUM_PRODUCERS); do
    CONTAINER=$(sudo docker-compose ps -q producer | sed -n ${i}p)
    if [ ! -z "$CONTAINER" ]; then
        CONTAINER_NAME=$(sudo docker ps --filter "id=$CONTAINER" --format "{{.Names}}")
        echo "  Productor $i: sudo docker logs -f $CONTAINER_NAME"
    fi
done

echo ""
echo "Para ver logs de los consumidores:"
for i in $(seq 1 $NUM_CONSUMERS); do
    CONTAINER=$(sudo docker-compose ps -q consumer | sed -n ${i}p)
    if [ ! -z "$CONTAINER" ]; then
        CONTAINER_NAME=$(sudo docker ps --filter "id=$CONTAINER" --format "{{.Names}}")
        echo "  Consumidor $i: sudo docker logs -f $CONTAINER_NAME"
    fi
done

echo ""
print_header "EXPERIMENTO INICIADO"
echo "Configuración:"
echo "  - Productores: $NUM_PRODUCERS"
echo "  - Consumidores: $NUM_CONSUMERS"
echo "  - Tasa máxima: $MAX_RATE eventos/segundo"
echo ""
echo "Los productores ejecutarán las pruebas automáticamente."
echo "Los resultados se guardarán en:"
echo "  - ./data/results/performance_results.csv"
echo "  - ./data/results/detailed_metrics.csv"
echo ""
echo "Para analizar resultados después:"
echo "  python analyze_consumer_scaling.py --show"
