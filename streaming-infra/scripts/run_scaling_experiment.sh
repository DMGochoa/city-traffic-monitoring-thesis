#!/bin/bash

# Script para ejecutar experimentos con escalado automático de productores y consumidores
# Uso: ./run_scaling_experiment.sh <tasa_objetivo> [num_consumers] [num_producers]

sudo docker-compose down
docker stop producer_1 producer_2 producer_3 2>/dev/null; docker rm producer_1 producer_2 producer_3 2>/dev/null; echo "Producers limpiados

if [ -z "$1" ]; then
    echo "Error: Debe proporcionar la tasa objetivo de eventos/segundo"
    echo "Uso: $0 <tasa_objetivo> [num_consumers] [num_producers]"
    echo ""
    echo "Ejemplos:"
    echo "  $0 10000           # 10k ev/s, auto-configura producers y consumers"
    echo "  $0 30000 2         # 30k ev/s, 2 consumers, auto-configura producers"
    echo "  $0 50000 3 3       # 50k ev/s, 3 consumers, 3 producers (manual)"
    exit 1
fi

TARGET_RATE=$1

# Auto-configurar número de producers según la tasa si no se especifica
if [ -z "$3" ]; then
    if [ $TARGET_RATE -le 25000 ]; then
        NUM_PRODUCERS=1
    elif [ $TARGET_RATE -le 50000 ]; then
        NUM_PRODUCERS=2
    else
        NUM_PRODUCERS=3
    fi
else
    NUM_PRODUCERS=$3
fi

# Auto-configurar número de consumers según la tasa si no se especifica
if [ -z "$2" ]; then
    if [ $TARGET_RATE -le 10000 ]; then
        NUM_CONSUMERS=1
    elif [ $TARGET_RATE -le 30000 ]; then
        NUM_CONSUMERS=2
    else
        NUM_CONSUMERS=3
    fi
else
    NUM_CONSUMERS=$2
fi

echo "======================================================"
echo "EJECUTANDO EXPERIMENTO"
echo "======================================================"
echo "Tasa objetivo: $TARGET_RATE eventos/segundo"
echo "Número de productores: $NUM_PRODUCERS"
echo "Número de consumidores: $NUM_CONSUMERS"
echo "Tasa por productor: $((TARGET_RATE / NUM_PRODUCERS)) ev/s"
echo "======================================================"
echo ""

# Preguntar confirmación
read -p "¿Continuar con esta configuración? (s/n): " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Ss]$ ]]; then
    echo "Experimento cancelado"
    exit 0
fi

# Escalar consumidores
echo ""
echo "Escalando consumidores a $NUM_CONSUMERS instancia(s)..."
./scale_consumers.sh $NUM_CONSUMERS
if [ $? -ne 0 ]; then
    echo "Error al escalar consumidores"
    exit 1
fi

# Escalar productores
echo ""
echo "Escalando productores a $NUM_PRODUCERS instancia(s)..."
./scale_producers.sh $NUM_PRODUCERS
if [ $? -ne 0 ]; then
    echo "Error al escalar productores"
    exit 1
fi

# Esperar a que todos estén listos
echo ""
echo "Esperando 15 segundos para que los servicios se estabilicen..."
sleep 15

# Mostrar estado
echo ""
echo "Estado de los servicios:"
echo "------------------------"
docker ps --filter "name=producer\|consumer" --format "table {{.Names}}\t{{.Status}}"

echo ""
echo "======================================================"
echo "Sistema listo para el experimento"
echo "======================================================"
echo ""
echo "Los productores se distribuirán la carga de $TARGET_RATE ev/s automáticamente"
echo "  - Cada productor generará aproximadamente $((TARGET_RATE / NUM_PRODUCERS)) eventos/segundo"
echo ""
echo "Para monitorear el experimento:"
echo "  docker-compose logs -f producer"
echo "  docker-compose logs -f consumer"
echo ""
echo "Los resultados se guardarán en ./data/results/"
echo ""
