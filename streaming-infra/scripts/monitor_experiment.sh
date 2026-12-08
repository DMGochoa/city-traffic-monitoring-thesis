#!/bin/bash

# Script para monitorear el progreso de los experimentos de los producers
# Uso: ./monitor_experiment.sh [producer_id]

PRODUCER=${1:-producer_1}

echo "════════════════════════════════════════════════════════════"
echo "  MONITOR DE EXPERIMENTOS - $PRODUCER"
echo "════════════════════════════════════════════════════════════"
echo ""

# Verificar que el producer existe
if ! docker ps --format "{{.Names}}" | grep -q "^${PRODUCER}$"; then
    echo "❌ Error: El producer '$PRODUCER' no está corriendo"
    echo ""
    echo "Producers disponibles:"
    docker ps --filter "name=producer" --format "  • {{.Names}}"
    exit 1
fi

echo "📊 Monitoreando progreso del experimento..."
echo "   Presiona Ctrl+C para detener el monitoreo"
echo ""

# Función para obtener el progreso
get_progress() {
    local prueba=$(docker logs $PRODUCER 2>&1 | grep "PRUEBA [0-9]*/[0-9]*:" | tail -1)
    local tasa_actual=$(docker logs $PRODUCER 2>&1 | grep "Tasa TOTAL objetivo:" | tail -1 | awk '{print $6}')
    local metricas=$(docker logs $PRODUCER 2>&1 | grep "MÉTRICAS |" | tail -1)
    
    echo "Última prueba: $prueba"
    echo "Tasa actual: $tasa_actual eventos/segundo"
    
    if [ ! -z "$metricas" ]; then
        echo "Métricas: $metricas"
    fi
}

# Función para verificar si terminó
check_completion() {
    docker logs $PRODUCER 2>&1 | grep -q "EXPERIMENTO COMPLETADO EXITOSAMENTE"
    return $?
}

# Loop de monitoreo
while true; do
    clear
    echo "════════════════════════════════════════════════════════════"
    echo "  MONITOR DE EXPERIMENTOS - $PRODUCER"
    echo "  $(date '+%Y-%m-%d %H:%M:%S')"
    echo "════════════════════════════════════════════════════════════"
    echo ""
    
    # Verificar si el container está corriendo
    if ! docker ps --format "{{.Names}}" | grep -q "^${PRODUCER}$"; then
        echo "⚠️  El producer se detuvo"
        echo ""
        
        # Verificar si completó exitosamente
        if check_completion; then
            echo "✅ ¡EXPERIMENTO COMPLETADO EXITOSAMENTE!"
            echo ""
            echo "📁 Archivos de resultados disponibles:"
            docker exec $PRODUCER ls -lh /tmp/*.csv 2>/dev/null || echo "   No se pudieron listar los archivos"
            echo ""
            echo "📋 Para copiar los resultados:"
            echo "   docker cp $PRODUCER:/tmp/performance_results.csv ./"
            echo "   docker cp $PRODUCER:/tmp/detailed_metrics.csv ./"
            echo ""
            echo "📊 Para analizar:"
            echo "   python3 analyze_consumer_scaling.py"
        else
            echo "❌ El experimento se detuvo inesperadamente"
            echo ""
            echo "Ver los últimos logs:"
            echo "   docker logs $PRODUCER 2>&1 | tail -50"
        fi
        
        exit 0
    fi
    
    # Mostrar progreso
    get_progress
    echo ""
    
    # Verificar si completó
    if check_completion; then
        echo ""
        echo "════════════════════════════════════════════════════════════"
        echo "✅ ¡EXPERIMENTO COMPLETADO EXITOSAMENTE!"
        echo "════════════════════════════════════════════════════════════"
        echo ""
        echo "📁 Archivos de resultados disponibles en $PRODUCER:"
        docker exec $PRODUCER ls -lh /tmp/*.csv 2>/dev/null
        echo ""
        echo "📋 Para copiar los resultados ejecuta:"
        echo ""
        echo "   docker cp $PRODUCER:/tmp/performance_results.csv ./data/results/"
        echo "   docker cp $PRODUCER:/tmp/detailed_metrics.csv ./data/results/"
        echo ""
        echo "📊 Luego analiza con:"
        echo ""
        echo "   python3 analyze_consumer_scaling.py"
        echo ""
        echo "════════════════════════════════════════════════════════════"
        
        # Notificación visual
        echo -e "\a"  # Beep
        
        exit 0
    fi
    
    echo "⏳ Experimento en progreso... (actualiza cada 10 segundos)"
    echo "   Presiona Ctrl+C para detener el monitoreo"
    
    sleep 10
done
