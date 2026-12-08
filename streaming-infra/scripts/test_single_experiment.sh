#!/bin/bash

# Script de prueba simple para validar un solo experimento

set -e

echo "=================================="
echo "PRUEBA DE EXPERIMENTO ÚNICO"
echo "=================================="

# Configuración
NUM_PRODUCERS=2
NUM_CONSUMERS=1
OUTPUT_DIR="./data/results/experiments"
mkdir -p "$OUTPUT_DIR"

echo "Configuración:"
echo "  Producers: $NUM_PRODUCERS"
echo "  Consumers: $NUM_CONSUMERS"
echo ""

# Limpiar containers previos
echo "Limpiando containers previos..."
docker ps -a --filter "name=producer" -q | xargs -r docker stop 2>/dev/null || true
docker ps -a --filter "name=producer" -q | xargs -r docker rm 2>/dev/null || true

# Limpiar archivos de resultados previos
echo "Limpiando resultados previos en ./data/results/..."
sudo rm -f ./data/results/performance_results.csv
sudo rm -f ./data/results/detailed_metrics.csv

# Escalar consumers
echo "Escalando a $NUM_CONSUMERS consumer(s)..."
./scale_consumers.sh "$NUM_CONSUMERS"

sleep 3

# Escalar producers
echo "Escalando a $NUM_PRODUCERS producer(s)..."
./scale_producers.sh "$NUM_PRODUCERS"

echo ""
echo "Esperando que los producers terminen..."
echo "(Esto tomará ~10-15 minutos)"
echo ""

# Esperar a que producer_1 termine
while true; do
    STATUS=$(docker inspect -f '{{.State.Status}}' producer_1 2>/dev/null || echo "unknown")
    
    if [ "$STATUS" = "exited" ]; then
        EXIT_CODE=$(docker inspect -f '{{.State.ExitCode}}' producer_1)
        if [ "$EXIT_CODE" = "0" ]; then
            echo "✓ Producer_1 completado exitosamente"
            break
        else
            echo "✗ Producer_1 terminó con error: $EXIT_CODE"
            exit 1
        fi
    fi
    
    echo "  Esperando... ($(date '+%H:%M:%S'))"
    sleep 30
done

# Esperar un poco para que se escriban los archivos
sleep 2

# Verificar archivos
echo ""
echo "Verificando archivos generados:"
ls -lh ./data/results/performance_results.csv ./data/results/detailed_metrics.csv 2>/dev/null || echo "  Archivos no encontrados"

# Copiar resultados
echo ""
echo "Copiando resultados a $OUTPUT_DIR/..."

if [ -f "./data/results/performance_results.csv" ]; then
    FILESIZE=$(stat -c%s "./data/results/performance_results.csv" 2>/dev/null)
    if [ "$FILESIZE" -gt 0 ]; then
        cp "./data/results/performance_results.csv" "$OUTPUT_DIR/performance_results_test.csv"
        echo "✓ performance_results_test.csv copiado ($FILESIZE bytes)"
    else
        echo "✗ performance_results.csv está vacío"
        exit 1
    fi
else
    echo "✗ performance_results.csv no existe"
    exit 1
fi

if [ -f "./data/results/detailed_metrics.csv" ]; then
    cp "./data/results/detailed_metrics.csv" "$OUTPUT_DIR/detailed_metrics_test.csv"
    FILESIZE=$(stat -c%s "$OUTPUT_DIR/detailed_metrics_test.csv" 2>/dev/null)
    echo "✓ detailed_metrics_test.csv copiado ($FILESIZE bytes)"
fi

echo ""
echo "=================================="
echo "PRUEBA COMPLETADA EXITOSAMENTE"
echo "=================================="
echo "Resultados en: $OUTPUT_DIR/"
ls -lh "$OUTPUT_DIR/"/*test.csv
