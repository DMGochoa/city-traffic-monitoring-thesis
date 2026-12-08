#!/bin/bash

# Script para esperar a que termine el experimento y copiar resultados automáticamente
# Uso: ./wait_and_collect.sh [producer_id]

PRODUCER=${1:-producer_1}
OUTPUT_DIR="./data/results"

echo "════════════════════════════════════════════════════════════"
echo "  ESPERANDO A QUE TERMINE EL EXPERIMENTO"
echo "════════════════════════════════════════════════════════════"
echo ""
echo "Producer: $PRODUCER"
echo "Directorio de salida: $OUTPUT_DIR"
echo ""

# Verificar que el producer existe
if ! docker ps --format "{{.Names}}" | grep -q "^${PRODUCER}$"; then
    echo "❌ Error: El producer '$PRODUCER' no está corriendo"
    exit 1
fi

# Crear directorio si no existe
mkdir -p "$OUTPUT_DIR"

echo "⏳ Esperando a que termine el experimento..."
echo "   (Puedes cerrar esta terminal, el script seguirá esperando)"
echo ""

# Esperar a que el container se detenga o complete
while docker ps --format "{{.Names}}" | grep -q "^${PRODUCER}$"; do
    # Verificar si completó exitosamente (aunque siga corriendo)
    if docker logs $PRODUCER 2>&1 | grep -q "EXPERIMENTO COMPLETADO EXITOSAMENTE"; then
        echo "✅ ¡Experimento completado!"
        break
    fi
    
    # Mostrar progreso cada minuto
    PRUEBA=$(docker logs $PRODUCER 2>&1 | grep "PRUEBA [0-9]*/[0-9]*:" | tail -1 | awk '{print $3}')
    if [ ! -z "$PRUEBA" ]; then
        echo "[$(date '+%H:%M:%S')] Progreso: $PRUEBA"
    fi
    
    sleep 60
done

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  COPIANDO RESULTADOS"
echo "════════════════════════════════════════════════════════════"
echo ""

# Copiar resultados
TIMESTAMP=$(date '+%Y%m%d_%H%M%S')

if docker exec $PRODUCER test -f /tmp/performance_results.csv 2>/dev/null; then
    echo "📄 Copiando performance_results.csv..."
    docker cp $PRODUCER:/tmp/performance_results.csv "$OUTPUT_DIR/performance_results_${TIMESTAMP}.csv"
    echo "   ✓ Guardado en: $OUTPUT_DIR/performance_results_${TIMESTAMP}.csv"
else
    echo "⚠️  No se encontró performance_results.csv"
fi

if docker exec $PRODUCER test -f /tmp/detailed_metrics.csv 2>/dev/null; then
    echo "📄 Copiando detailed_metrics.csv..."
    docker cp $PRODUCER:/tmp/detailed_metrics.csv "$OUTPUT_DIR/detailed_metrics_${TIMESTAMP}.csv"
    echo "   ✓ Guardado en: $OUTPUT_DIR/detailed_metrics_${TIMESTAMP}.csv"
else
    echo "⚠️  No se encontró detailed_metrics.csv"
fi

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  ✅ PROCESO COMPLETADO"
echo "════════════════════════════════════════════════════════════"
echo ""
echo "📁 Archivos guardados en: $OUTPUT_DIR/"
echo ""
echo "📊 Para analizar los resultados ejecuta:"
echo "   python3 analyze_consumer_scaling.py"
echo ""

# Mostrar resumen de archivos
echo "Archivos en $OUTPUT_DIR/:"
ls -lh "$OUTPUT_DIR/"*.csv 2>/dev/null | tail -5

echo ""
echo "🎉 ¡Resultados listos para análisis!"
