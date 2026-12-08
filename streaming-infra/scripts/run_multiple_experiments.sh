#!/bin/bash

# Script para ejecutar múltiples experimentos con diferentes configuraciones
# Guarda cada snapshot en archivos separados y mantiene un CSV consolidado

# Configuración
set -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Colores para output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Directorio para resultados
RESULTS_DIR="$PROJECT_ROOT/data/results/experiments"
mkdir -p "$RESULTS_DIR"

# Función para logging
log() {
    echo -e "${BLUE}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

# Inicia captura de métricas de docker stats en background
start_docker_stats_logger() {
    local output_file=$1
    echo "timestamp,name,cpu_perc,mem_usage,net_io,block_io" > "$output_file"
    (
        while true; do
            local ts
            ts=$(date '+%Y-%m-%dT%H:%M:%S')
            docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.NetIO}},{{.BlockIO}}" \
                | awk -v ts="$ts" -F',' '$1 ~ /^(kafka|producer_|consumer_)/ {print ts "," $0}'
            sleep 5
        done
    ) >> "$output_file" &
    DOCKER_STATS_PID=$!
}

stop_docker_stats_logger() {
    if [ -n "$DOCKER_STATS_PID" ] && kill -0 "$DOCKER_STATS_PID" 2>/dev/null; then
        kill "$DOCKER_STATS_PID" 2>/dev/null || true
        wait "$DOCKER_STATS_PID" 2>/dev/null || true
        DOCKER_STATS_PID=""
    fi
}
# Ejecutemos el ab_heavy y a partir de esto porcedemos a revisar el cluster Kafka multi-broker.  
# Función para limpiar containers anteriores
cleanup_containers() {
    log "Limpiando containers de experimentos anteriores..."
    
    # Detener y eliminar producers
    for i in {1..10}; do
        if docker ps -a | grep -q "producer_$i"; then
            docker stop "producer_$i" 2>/dev/null || true
            docker rm "producer_$i" 2>/dev/null || true
        fi
    done
    
    # Detener y eliminar consumers
    for i in {1..10}; do
        if docker ps -a | grep -q "consumer_$i"; then
            docker stop "consumer_$i" 2>/dev/null || true
            docker rm "consumer_$i" 2>/dev/null || true
        fi
    done
    
    success "Containers limpiados"
}

# Función para limpieza profunda entre experimentos
deep_cleanup() {
    log "=========================================="
    log "LIMPIEZA PROFUNDA DEL SISTEMA"
    log "=========================================="
    
    # Detener y eliminar producers explícitamente
    log "Deteniendo producers..."
    docker stop producer_1 producer_2 producer_3 producer_4 producer_5 2>/dev/null || true
    docker rm producer_1 producer_2 producer_3 producer_4 producer_5 2>/dev/null || true
    
    # Detener y eliminar consumers explícitamente
    log "Deteniendo consumers..."
    docker stop consumer_1 consumer_2 consumer_3 consumer_4 consumer_5 2>/dev/null || true
    docker rm consumer_1 consumer_2 consumer_3 consumer_4 consumer_5 2>/dev/null || true
    
    # Esperar a que containers terminen completamente
    log "Esperando a que containers terminen completamente (10 segundos)..."
    sleep 10
    
    # NO HACER docker-compose down - causa problemas de red
    # En su lugar, limpiar solo los datos
    
    # CRÍTICO: Limpiar checkpoints de Spark para evitar conflictos de metadata
    log "Limpiando checkpoints de Spark..."
    sudo rm -rf "$PROJECT_ROOT/data/spark-checkpoint"/* 2>/dev/null || true
    sudo mkdir -p "$PROJECT_ROOT/data/spark-checkpoint" 2>/dev/null || true
    sudo chmod -R 777 "$PROJECT_ROOT/data/spark-checkpoint" 2>/dev/null || true

    # Limpiar datos procesados para evitar conflictos
    log "Limpiando datos procesados anteriores..."
    sudo rm -rf "$PROJECT_ROOT/data/processed"/* 2>/dev/null || true
    sudo mkdir -p "$PROJECT_ROOT/data/processed" 2>/dev/null || true
    sudo chmod -R 777 "$PROJECT_ROOT/data/processed" 2>/dev/null || true
    
    success "Limpieza profunda completada"
    
    # Verificar que Kafka y Zookeeper estén corriendo
    log "Verificando que Kafka y Zookeeper estén activos..."
    if ! docker ps | grep -q kafka; then
        log "Kafka no está corriendo, iniciando servicios base..."
        docker compose -f "$PROJECT_ROOT/docker-compose.yml" up -d kafka zookeeper 2>/dev/null || true
        log "Esperando a que Kafka y Zookeeper estén listos (45 segundos)..."
        sleep 45
    else
        log "Kafka y Zookeeper ya están activos"
        sleep 10
    fi
    
    # Recrear topic con las particiones correctas
    setup_kafka_topic 3

    success "Sistema listo para el siguiente experimento"
}

# Función para crear/recrear el topic plate-events con N particiones
setup_kafka_topic() {
    local partitions=${1:-3}
    log "Recreando topic 'plate-events' con $partitions particiones..."
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --delete --topic plate-events 2>/dev/null || true
    sleep 2
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --create --topic plate-events \
        --partitions "$partitions" \
        --replication-factor 1 2>/dev/null || true
    success "Topic 'plate-events' listo con $partitions particiones"
}

# Función para esperar que los producers terminen con monitoreo en tiempo real
wait_for_completion() {
    local producer_name=$1
    local max_wait=$2  # En minutos
    local start_time=$(date +%s)
    local timeout=$((max_wait * 60))
    
    log "Monitoreando progreso de $producer_name..."
    
    # Tasas que se están probando (deben coincidir con RATES_TO_TEST en main.py)
    local rates=(1 10 100 500 1000 5000 10000 20000 25000 50000 75000)
    local total_rates=${#rates[@]}
    local current_test=0
    local last_test=""
    
    while true; do
        # Verificar si el container existe
        if ! docker ps -a --format '{{.Names}}' | grep -q "^${producer_name}$"; then
            error "Container $producer_name no existe"
            return 1
        fi
        
        # Verificar el estado
        local status=$(docker inspect -f '{{.State.Status}}' "$producer_name" 2>/dev/null || echo "unknown")
        
        if [ "$status" = "exited" ]; then
            local exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$producer_name")
            if [ "$exit_code" = "0" ]; then
                success "$producer_name completado exitosamente"
                return 0
            else
                error "$producer_name terminó con código de error: $exit_code"
                return 1
            fi
        fi
        
        # Verificar timeout
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -gt $timeout ]; then
            error "Timeout esperando que $producer_name termine"
            return 1
        fi
        
        # Detectar en qué tasa está actualmente
        local log_output=$(docker logs "$producer_name" 2>&1 | grep "PRUEBA" | tail -1)
        if [ -n "$log_output" ]; then
            # Extraer el número de prueba (ej: "PRUEBA 5/9")
            if [[ $log_output =~ PRUEBA\ ([0-9]+)/([0-9]+) ]]; then
                current_test="${BASH_REMATCH[1]}"
                total_tests="${BASH_REMATCH[2]}"
                
                # Extraer la tasa actual
                if [[ $log_output =~ ([0-9]+)\ eventos/segundo ]]; then
                    current_rate="${BASH_REMATCH[1]}"
                    
                    # Solo mostrar si cambió la prueba
                    if [ "$last_test" != "$current_test" ]; then
                        log "📊 Progreso: Prueba $current_test/$total_tests - Tasa: $current_rate ev/s"
                        last_test="$current_test"
                    fi
                fi
            fi
        fi
        
        sleep 10
    done
}

# Función para copiar resultados
copy_results() {
    local producer_name=$1
    local output_file=$2
    
    log "Copiando resultados a $output_file..."
    
    # Los resultados ya están en ./data/results/ gracias al volumen montado
    # Solo necesitamos moverlos a la carpeta de experiments
    
    if [ ! -f "$PROJECT_ROOT/data/results/performance_results.csv" ]; then
        error "No se encontraron resultados en $PROJECT_ROOT/data/results/performance_results.csv"
        return 1
    fi

    # Copiar archivos
    cp "$PROJECT_ROOT/data/results/performance_results.csv" "$output_file"
    local file_size=$(stat -f%z "$output_file" 2>/dev/null || stat -c%s "$output_file" 2>/dev/null)
    success "Resultados copiados: $output_file (${file_size} bytes)"
    
    # También copiar detailed metrics
    local detailed_file="${output_file%.csv}_detailed.csv"
    if [ -f "$PROJECT_ROOT/data/results/detailed_metrics.csv" ]; then
        cp "$PROJECT_ROOT/data/results/detailed_metrics.csv" "$detailed_file"
        local detailed_size=$(stat -f%z "$detailed_file" 2>/dev/null || stat -c%s "$detailed_file" 2>/dev/null)
        log "Métricas detalladas copiadas: $detailed_file (${detailed_size} bytes)"
    fi
    
    return 0
}

# Función para ejecutar un experimento
run_experiment() {
    local exp_num=$1
    local rate=$2
    local num_producers=$3
    local num_consumers=$4
    
    log "=========================================="
    log "EXPERIMENTO #$exp_num"
    log "  Rate: $rate ev/s"
    log "  Producers: $num_producers"
    log "  Consumers: $num_consumers"
    log "=========================================="
    
    # Limpiar containers anteriores
    cleanup_containers
    
    # Limpiar checkpoints de Spark
    log "Limpiando checkpoints de Spark..."
    rm -rf "$PROJECT_ROOT/data/spark-checkpoint"/* 2>/dev/null || true
    
    # Escalar consumers
    log "Escalando a $num_consumers consumer(s)..."
    if ! HEAVY_PROCESSING=${HEAVY_PROCESSING:-0} HEAVY_SLEEP_MS=${HEAVY_SLEEP_MS:-200} ./scale_consumers.sh "$num_consumers"; then
        error "Error escalando consumers"
        return 1
    fi
    
    sleep 5
    
    # Escalar producers (pasando el número de consumers y un ID de experimento compartido)
    log "Escalando a $num_producers producer(s)..."
    local experiment_id="exp${exp_num}_$(date '+%Y%m%d_%H%M%S')"
    log "Experiment ID compartido: $experiment_id"
    if ! EXPERIMENT_ID=$experiment_id TOTAL_CONSUMERS=$num_consumers ./scale_producers.sh "$num_producers"; then
        error "Error escalando producers"
        return 1
    fi
    
    # Calcular tiempo estimado
    # Cada tasa se prueba por 60 segundos + overhead
    # RATES_TO_TEST = [1, 10, 100, 500, 1000, 5000, 10000, 20000, 25000, 50000, 75000]
    # Son 11 tasas, ~12-14 minutos por experimento
    local estimated_minutes=20
    
    log "Esperando que el experimento complete (estimado: $estimated_minutes minutos)..."

    local stats_file="${RESULTS_DIR}/docker_stats_exp_${exp_num}.csv"
    log "Iniciando captura de docker stats: $stats_file"
    start_docker_stats_logger "$stats_file"
    
    # Esperar a que termine
    if ! wait_for_completion "producer_1" "$estimated_minutes"; then
        stop_docker_stats_logger
        error "Experimento #$exp_num falló"
        return 1
    fi
    stop_docker_stats_logger
    
    # Copiar snapshot de resultados después de este experimento
    local output_file="${RESULTS_DIR}/performance_results_${exp_num}.csv"
    if ! copy_results "producer_1" "$output_file"; then
        error "Error copiando resultados del experimento #$exp_num"
        # No retornar error, continuar con siguiente experimento
        warning "Continuando con el siguiente experimento..."
    else
        success "Experimento #$exp_num completado exitosamente"
        log "Snapshot guardado en: $output_file"
    fi
    
    return 0
}

# Función principal
main() {
    local mode=${1:-default}
    local heavy_processing=0
    local heavy_sleep_ms=200

    log "========================================"
    log "EJECUTOR DE EXPERIMENTOS MÚLTIPLES"
    log "========================================"
    log "Modo: $mode"
    
    # Verificar que Docker esté corriendo
    if ! docker ps > /dev/null 2>&1; then
        error "Docker no está corriendo"
        exit 1
    fi
    
    # INICIAR SERVICIOS BASE (Kafka y Zookeeper)
    log "Verificando servicios base (Kafka y Zookeeper)..."
    if ! docker ps | grep -q kafka; then
        log "Iniciando Kafka y Zookeeper..."
        docker compose -f "$PROJECT_ROOT/docker-compose.yml" up -d kafka zookeeper 2>/dev/null || true
        log "Esperando a que Kafka y Zookeeper estén listos (45 segundos)..."
        sleep 45
        success "Kafka y Zookeeper iniciados correctamente"
    else
        success "Kafka y Zookeeper ya están activos"
    fi
    setup_kafka_topic 3
    log ""

    # Verificar que los scripts necesarios existan
    for script in scale_producers.sh scale_consumers.sh; do
        if [ ! -f "./$script" ]; then
            error "Script requerido no encontrado: $script"
            exit 1
        fi
        if [ ! -x "./$script" ]; then
            chmod +x "./$script"
        fi
    done
    
    # LIMPIEZA DE ARCHIVOS CSV ANTERIORES
    log "Limpiando archivos CSV de experimentos anteriores..."
    if [ -f "$PROJECT_ROOT/data/results/performance_results.csv" ]; then
        rm -f "$PROJECT_ROOT/data/results/performance_results.csv"
        log "  ✓ Eliminado: performance_results.csv"
    fi
    if ls "$PROJECT_ROOT/data/results/performance_results_producer_"*.csv >/dev/null 2>&1; then
        rm -f "$PROJECT_ROOT/data/results/performance_results_producer_"*.csv
        log "  ✓ Eliminados: performance_results_producer_*.csv"
    fi
    if [ -f "$PROJECT_ROOT/data/results/detailed_metrics.csv" ]; then
        rm -f "$PROJECT_ROOT/data/results/detailed_metrics.csv"
        log "  ✓ Eliminado: detailed_metrics.csv"
    fi
    success "Archivos CSV listos para nuevos experimentos"
    log ""
    
    # CONFIGURACIONES DE EXPERIMENTOS
    # Formato: "RATE NUM_PRODUCERS NUM_CONSUMERS"
    # NOTA: Rate es informativo; las tasas reales se toman de RATES_TO_TEST en el producer.
    declare -a EXPERIMENTS=()
    case "$mode" in
        ab_producers)
            EXPERIMENTS=(
                "50000 1 1"
                "50000 2 1"
                "50000 3 1"
            )
            ;;
        ab_consumers)
            EXPERIMENTS=(
                "50000 1 1"
                "50000 1 2"
                "50000 1 3"
            )
            ;;
        ab_consumers_3p)
            EXPERIMENTS=(
                "50000 3 1"
                "50000 3 2"
                "50000 3 3"
            )
            ;;
        ab_heavy)
            heavy_processing=1
            heavy_sleep_ms=200
            EXPERIMENTS=(
                "50000 1 1"
                "50000 1 2"
                "50000 1 3"
            )
            ;;
        *)
            EXPERIMENTS=(
                "50000 1 1"
                "50000 1 2"
                "50000 1 3"
            )
            ;;
    esac
    
    local total_experiments=${#EXPERIMENTS[@]}
    log "Total de experimentos a ejecutar: $total_experiments"
    log ""
    
    # Mostrar configuraciones
    for i in "${!EXPERIMENTS[@]}"; do
        local config=(${EXPERIMENTS[$i]})
        log "Experimento $((i+1)): Rate=${config[0]} ev/s, Producers=${config[1]}, Consumers=${config[2]}"
    done
    log ""
    
    # Confirmar con el usuario
    read -p "¿Continuar con estos experimentos? (y/n) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        warning "Operación cancelada por el usuario"
        exit 0
    fi
    
    # Registrar tiempo de inicio
    local start_time=$(date +%s)
    
    # Ejecutar cada experimento
    local successful=0
    local failed=0
    
    for i in "${!EXPERIMENTS[@]}"; do
        local exp_num=$((i+1))
        local config=(${EXPERIMENTS[$i]})
        local rate=${config[0]}
        local num_producers=${config[1]}
        local num_consumers=${config[2]}
        
        log ""
        log "Iniciando experimento $exp_num de $total_experiments..."
        
        if HEAVY_PROCESSING=$heavy_processing HEAVY_SLEEP_MS=$heavy_sleep_ms run_experiment "$exp_num" "$rate" "$num_producers" "$num_consumers"; then
            ((successful++))
        else
            ((failed++))
            warning "Experimento #$exp_num falló, continuando con el siguiente..."
        fi
        
        # Limpieza profunda y pausa entre experimentos
        if [ $exp_num -lt $total_experiments ]; then
            log ""
            log "Preparando sistema para el siguiente experimento..."
            deep_cleanup
            log "Pausa de 20 segundos antes del siguiente experimento..."
            sleep 20
        fi
    done
    
    # Resumen final
    local end_time=$(date +%s)
    local total_time=$((end_time - start_time))
    local hours=$((total_time / 3600))
    local minutes=$(( (total_time % 3600) / 60 ))
    local seconds=$((total_time % 60))
    
    log ""
    log "========================================"
    log "RESUMEN DE EXPERIMENTOS"
    log "========================================"
    log "Total ejecutados: $total_experiments"
    success "Exitosos: $successful"
    if [ $failed -gt 0 ]; then
        error "Fallidos: $failed"
    fi
    log "Tiempo total: ${hours}h ${minutes}m ${seconds}s"
    log ""
    
    # COPIAR ARCHIVOS CONSOLIDADOS FINALES
    log "Copiando archivos consolidados finales..."
    
    if [ -f "$PROJECT_ROOT/data/results/performance_results.csv" ]; then
        local timestamp=$(date '+%Y%m%d_%H%M%S')
        cp "$PROJECT_ROOT/data/results/performance_results.csv" "${RESULTS_DIR}/consolidated_results_${timestamp}.csv"
        local size=$(stat -f%z "${RESULTS_DIR}/consolidated_results_${timestamp}.csv" 2>/dev/null || stat -c%s "${RESULTS_DIR}/consolidated_results_${timestamp}.csv" 2>/dev/null)
        success "Resultados consolidados: ${RESULTS_DIR}/consolidated_results_${timestamp}.csv (${size} bytes)"
    fi
    
    if [ -f "$PROJECT_ROOT/data/results/detailed_metrics.csv" ]; then
        local timestamp=$(date '+%Y%m%d_%H%M%S')
        cp "$PROJECT_ROOT/data/results/detailed_metrics.csv" "${RESULTS_DIR}/consolidated_detailed_${timestamp}.csv"
        local size=$(stat -f%z "${RESULTS_DIR}/consolidated_detailed_${timestamp}.csv" 2>/dev/null || stat -c%s "${RESULTS_DIR}/consolidated_detailed_${timestamp}.csv" 2>/dev/null)
        success "Métricas consolidadas: ${RESULTS_DIR}/consolidated_detailed_${timestamp}.csv (${size} bytes)"
    fi
    
    log ""
    log "Resultados guardados en: $RESULTS_DIR/"
    log ""
    
    # Listar archivos de resultados
    log "Archivos de resultados:"
    ls -lh "$RESULTS_DIR"/consolidated_*.csv 2>/dev/null || log "  (ninguno)"
    ls -lh "$RESULTS_DIR"/performance_results_*.csv 2>/dev/null
    
    # Limpiar al final
    log ""
    log "Limpiando containers..."
    cleanup_containers
    
    log ""
    success "¡Proceso completado!"
}

# Ejecutar
main "$@"
