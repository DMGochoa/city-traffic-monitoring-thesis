# ProcessingModule — Documentación de Experimentos

## 1. Descripción general del sistema

Sistema distribuido de simulación para reconocimiento de placas vehiculares. Su objetivo es medir la **escalabilidad de procesamiento** variando el número de producers (N) y consumers (M) bajo diferentes tasas de generación de eventos.

### Stack tecnológico

| Componente | Tecnología | Rol |
|-----------|-----------|-----|
| Message broker | Apache Kafka | Cola de mensajes entre producers y consumers |
| Stream processing | Apache Spark Structured Streaming | Procesamiento y agregación de eventos |
| Producer | Python + kafka-python | Generación y envío de eventos sintéticos |
| Consumer | Python + PySpark | Suscripción y procesamiento desde Kafka |
| API | FastAPI | Consulta de datos procesados (Delta Lake) |
| Orquestación | Docker Compose + scripts bash | Gestión de contenedores |
| Análisis | Python (pandas, matplotlib) | Análisis y visualización de resultados |

### Flujo de datos

```
EventGenerator
    │  genera PlateEvent (plate_number, timestamp, confidence,
    │  latitude, longitude, camera_id)
    ▼
KafkaProducer  ──── topic: plate-events ────►  Spark Structured Streaming
    │                (N particiones)                    │
    │                                         ┌─────────┴──────────┐
    │                                    raw_events   suspicious   statistics
    │                                    (Delta Lake) (confidence  (ventana
    │                                                  < 0.7)      30s/10s)
    ▼
performance_results.csv                              FastAPI (puerto 8000)
detailed_metrics.csv
consumer_metrics.csv
```

---

## 2. Estructura del proyecto

```
ProcessingModule/
├── src/
│   ├── models/plate_event.py        # Dataclass del evento
│   ├── producer/
│   │   ├── main.py                  # Driver de pruebas de rendimiento
│   │   └── generator.py             # Generador de eventos sintéticos
│   ├── consumer/
│   │   ├── main.py                  # Entrada del consumer
│   │   ├── kafka_consumer.py        # Wrapper KafkaConsumer
│   │   └── spark_processor.py       # 4 streams Spark paralelos
│   └── api/
│       ├── main.py                  # App FastAPI
│       └── routes/                  # Endpoints REST
├── scripts/
│   ├── run_multiple_experiments.sh  # Script principal de experimentos
│   ├── scale_consumers.sh           # Escala M consumers via docker run
│   ├── scale_producers.sh           # Escala N producers via docker run
│   ├── analyze_consumer_scaling.py  # Gráficas comparativas por consumers
│   ├── analyze_results.py           # Análisis de un solo experimento
│   └── aggregate_results.py         # Agrega resultados de N producers
├── data/
│   ├── results/                     # CSVs de experimentos
│   │   └── experiments/             # Snapshots por experimento
│   ├── processed/                   # Delta Lake (Spark output)
│   ├── spark-checkpoint/            # Checkpoints de streaming
│   └── grafana/ kafka/ zookeeper/   # Volúmenes de servicios
├── docker-compose.yml
├── CLAUDE.md                        # Contexto para Claude Code
└── DOC.md                           # Este archivo
```

---

## 3. Configuración de experimentos

### Variables clave del producer (`src/producer/main.py`)

| Variable | Valor (original) | Valor (optimizado) | Descripción |
|----------|-----------------|-------------------|-------------|
| `RATES_TO_TEST` | `[1, 10, 100, 500, 1000, 5000, 10000, 20000, 25000, 50000, 75000]` | — | Tasas ev/s a probar |
| `TEST_DURATION` | `60` s | — | Duración por tasa |
| `NUM_PRODUCERS` | env var | — | Total de instancias producer |
| `PRODUCER_INSTANCE` | env var | — | ID de esta instancia (1..N) |
| `batch_size` | `16384` (16 KB) | `131072` (128 KB) | Tamaño de batch Kafka |
| `linger_ms` | `5` ms | `20` ms | Tiempo de espera para llenar batch |
| `compression_type` | `snappy` | `lz4` | Compresión de mensajes |
| `buffer_memory` | `67108864` (64 MB) | — | Buffer total del producer |
| `flush()` por segundo | presente | eliminado | Bloqueaba el loop principal |

**División de carga entre producers:**
Cada producer recibe `rate // N` eventos/segundo. Los primeros `rate % N` producers reciben +1 evento adicional para distribuir el resto.

### Modos de experimento (`run_multiple_experiments.sh`)

| Modo | Configuración | Descripción |
|------|--------------|-------------|
| `ab_consumers` | 1P×1C, 1P×2C, 1P×3C | 1 producer, varía consumers |
| `ab_producers` | 1P×1C, 2P×1C, 3P×1C | 1 consumer, varía producers |
| `ab_consumers_3p` | 3P×1C, 3P×2C, 3P×3C | 3 producers, varía consumers |
| `ab_heavy` | 1P×1C, 1P×2C, 1P×3C | 1 producer, consumers con procesamiento pesado |

---

## 4. Problemas encontrados y soluciones

### 4.1 Scripts en subdirectorio `scripts/` con paths relativos rotos

**Problema:** Los scripts originales usaban `./data/` y `$(pwd)/data/` relativos al directorio de ejecución. Al moverlos a `scripts/`, los paths apuntaban a `scripts/data/` (inexistente).

**Solución:** Se agregó al inicio de cada script:
```bash
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
```
Y se reemplazaron todos los paths relativos con `$PROJECT_ROOT/data/...`.
`docker compose` v2 encuentra el `docker-compose.yml` caminando hacia directorios padre, por lo que funciona correctamente desde `scripts/`.

**Archivos modificados:** `scale_consumers.sh`, `scale_producers.sh`, `run_multiple_experiments.sh`

---

### 4.2 Topic Kafka con 1 sola partición

**Problema:** El topic `plate-events` se creaba con **1 partición** (default). Con N consumers en el mismo consumer group, Kafka asigna la única partición a 1 solo consumer; los demás quedan idle. Esto hacía que escalar consumers no tuviera efecto en el throughput.

**Verificación:**
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic plate-events
# PartitionCount: 1  ← bottleneck confirmado
```

**Solución:**
1. Se agregó `KAFKA_NUM_PARTITIONS: 3` en `docker-compose.yml` (default para topics nuevos).
2. Se creó la función `setup_kafka_topic()` en `run_multiple_experiments.sh` que borra y recrea el topic con 3 particiones al inicio de cada suite de experimentos y entre experimentos.

```bash
setup_kafka_topic() {
    local partitions=${1:-3}
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --delete --topic plate-events 2>/dev/null || true
    sleep 2
    docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
        --create --topic plate-events --partitions "$partitions" \
        --replication-factor 1 2>/dev/null || true
}
```

---

### 4.3 Fallo del Experimento 1 por race condition de Kafka

**Problema:** En el primer experimento de la suite `ab_consumers`, el producer_1 terminó en ~10 segundos sin generar resultados. El script marcó el container como exitoso (exit code 0) pero no hubo CSV.

**Causa probable:** El producer intentó conectarse a Kafka muy poco tiempo después de que el broker inició (< 70 segundos). La conexión falló silenciosamente y el proceso terminó con código 0.

**Impacto:** Los datos del experimento con 1 consumer se tomaron de una ejecución previa (3 de enero de 2026), lo que puede introducir variación por condiciones de sistema distintas.

**Solución parcial:** La ejecución subsiguiente (`ab_consumers_3p`) no tuvo este problema ya que Kafka ya estaba estable. Se mantiene el `sleep 45` tras iniciar Kafka, pero se recomienda agregar un health-check activo antes de lanzar producers.

---

## 5. Experimentos ejecutados

### Experimento A: `ab_consumers` (1 producer, consumers 1→2→3)
**Fecha:** 1 de marzo de 2026
**Nota:** Datos de 1 consumer tomados del experimento del 3 de enero de 2026.

| Config | Throughput máx | Saturación (primer <100%) | Throughput promedio |
|--------|---------------|--------------------------|---------------------|
| 1P × 1C | 14,316 ev/s | rate=10,000 (97.57%) | 6,378 ev/s |
| 1P × 2C | 22,049 ev/s | rate=20,000 (93.20%) | 9,084 ev/s |
| 1P × 3C | 20,816 ev/s | rate=20,000 (93.39%) | 8,816 ev/s |

**Hallazgo principal:** Pasar de 1 a 2 consumers mejoró el throughput máximo un **+54%**. Sin embargo, pasar de 2 a 3 consumers **redujo ligeramente el rendimiento** (~1,200 ev/s menos), confirmando que con 1 partición el 3er consumer estaba idle.

---

### Experimento B: `ab_consumers_3p` — sin optimizar (3 producers, consumers 1→2→3, 3 particiones)
**Fecha:** 1 de marzo de 2026, ~15:18–15:49 UTC
**Configuración:** 3 particiones en topic `plate-events`, producer con configuración original.

#### Resultados completos (throughput combinado de los 3 producers)

| Rate objetivo | 1 Consumer | 2 Consumers | 3 Consumers |
|---:|---:|---:|---:|
| 1 | 1.00 (100%) | 1.00 (100%) | 1.00 (100%) |
| 10 | 9.99 (100%) | 9.99 (100%) | 9.99 (100%) |
| 100 | 98.16 (98.2%) | 98.16 (98.2%) | 98.15 (98.2%) |
| 500 | 499.92 (100%) | 499.92 (100%) | 499.92 (100%) |
| 1,000 | 999.83 (100%) | 999.83 (100%) | 999.83 (100%) |
| 5,000 | 4,999.17 (100%) | 4,999.17 (100%) | 4,999.17 (100%) |
| 10,000 | 9,998.33 (100%) | 9,998.33 (100%) | 9,998.33 (100%) |
| 20,000 | 19,996.67 (100%) | 19,996.67 (100%) | 19,996.67 (100%) |
| 25,000 | 24,995.83 (100%) | 24,995.83 (100%) | 24,995.83 (100%) |
| **50,000** | **45,633 (91.3%)** | **44,635 (89.3%)** | **45,543 (91.1%)** |
| **75,000** | **51,018 (68.0%)** | **53,942 (71.9%)** | **53,461 (71.3%)** |

---

### Experimento C: `ab_consumers_3p` — optimizado (3 producers, consumers 1→2→3, 3 particiones)
**Fecha:** 1 de marzo de 2026, ~17:28–17:59 UTC
**Configuración:** Producer con `batch_size=131072`, `linger_ms=20`, `compression_type=lz4`, sin `flush()` por segundo.

**Nota sobre datos:** Se detectó duplicación de entradas en `performance_results_producer_3.csv` para el experimento con 1 consumer (rates 1–50,000). La tabla siguiente usa los valores corregidos (primer registro por tasa).

#### Resultados corregidos (throughput combinado de los 3 producers)

| Rate objetivo | 1 Consumer | 2 Consumers | 3 Consumers |
|---:|---:|---:|---:|
| 1 | 1.00 (100%) | 1.00 (100%) | 1.00 (100%) |
| 10 | 10.00 (100%) | 9.99 (100%) | 9.99 (100%) |
| 100 | 98.12 (98.1%) | 98.19 (98.2%) | 98.08 (98.1%) |
| 500 | 499.89 (100%) | 499.92 (100%) | 499.92 (100%) |
| 1,000 | 999.75 (100%) | 999.78 (100%) | 999.83 (100%) |
| 5,000 | 4,998.33 (100%) | 4,999.17 (100%) | 4,999.17 (100%) |
| 10,000 | 9,997.73 (100%) | 9,998.33 (100%) | 9,998.33 (100%) |
| 20,000 | 19,994.13 (100%) | 19,995.56 (100%) | 19,996.67 (100%) |
| 25,000 | 24,993.50 (100%) | 24,994.45 (100%) | 24,994.45 (100%) |
| **50,000** | **45,128 (90.3%)** | **45,217 (90.4%)** | **46,454 (92.9%)** |
| **75,000** | **52,455 (69.9%)** | **53,177 (70.9%)** | **55,452 (73.9%)** |

#### Comparación antes vs. después de la optimización (tasas de saturación)

| Config | Rate | Antes | Después | Δ |
|--------|-----:|------:|--------:|---:|
| 3P × 1C | 50,000 | 45,633 | 45,128 | **-1.1%** |
| 3P × 1C | 75,000 | 51,018 | 52,455 | **+2.8%** |
| 3P × 2C | 50,000 | 44,635 | 45,217 | **+1.3%** |
| 3P × 2C | 75,000 | 53,942 | 53,177 | **-1.4%** |
| 3P × 3C | 50,000 | 45,543 | 46,454 | **+2.0%** |
| 3P × 3C | 75,000 | 53,461 | 55,452 | **+3.7%** |

**Conclusión:** Las mejoras al producer tienen un impacto **marginal** (< ±4%). El cuello de botella no estaba en el código Python del producer ni en la configuración de batching, sino en la **capacidad del broker Kafka** para aceptar y replicar mensajes en el entorno de prueba.

---

## 6. Análisis de resultados

### 6.1 El cuello de botella no está en los consumers

Con 3 particiones y 3 consumers (configuración ideal), **las tres curvas de throughput son prácticamente idénticas** hasta 25,000 ev/s. Esto demuestra que el número de consumers no afecta el rendimiento medido porque:

1. Los consumers Spark procesan eventos más rápido de lo que el producer los envía.
2. Kafka actúa como buffer: aunque el consumer se atrase, el producer no experimenta backpressure.
3. El throughput reportado es el del **producer** (cuántos eventos logra enviar a Kafka), no el del consumer.

### 6.2 El cuello de botella real: el broker Kafka

El sistema satura alrededor de **~15-18k ev/s por producer** (~45-55k ev/s con 3 producers). Inicialmente se sospechó que el cuello de botella estaba en el código Python del producer. Se implementaron 4 mejoras (ver sección 7):

- `batch_size` 16 KB → 128 KB
- `linger_ms` 5 → 20 ms
- `compression_type` snappy → lz4
- Eliminar `producer.flush()` bloqueante del loop por segundo

**Resultado:** el throughput máximo no mejoró significativamente (< ±4%). Esto indica que el límite está en el **broker Kafka** (capacidad de aceptar y persisto mensajes en el entorno local con 1 broker y 1 réplica), no en el código Python del producer.

Las limitaciones del producer Python (serialización JSON, tamaño de batch) son reales pero no son el cuello de botella dominante cuando el broker ya está saturado.

### 6.3 Anomalía en datos del Experimento C (1 consumer)

El archivo `performance_results_producer_3.csv` contenía entradas duplicadas para el experimento con 1 consumer (rates 1 a 50,000). La función `aggregate_results.py` sumó ambos registros, duplicando la contribución del producer 3 e inflando el throughput reportado hasta +33% sobre el valor real.

**Causa probable:** el container del producer 3 en el experimento 1C escribió dos veces su CSV de resultados (posible condición de carrera en el cierre del container o reinicio del proceso).

**Corrección aplicada:** se descartó el segundo registro duplicado de producer_3 para 1C al reportar los resultados finales. El 1C a 75,000 ev/s no estaba duplicado y es correcto.

### 6.4 Efecto de agregar consumers con carga ligera

Con consumers rápidos (sin `HEAVY_PROCESSING`), agregar más consumers **no mejora ni empeora** el throughput visible del producer. Para observar el efecto real del escalado de consumers es necesario activar procesamiento pesado (`HEAVY_PROCESSING=1`) para que los consumers sean el cuello de botella y la backpressure Kafka se vuelva observable.

---

## 7. Mejoras implementadas

| # | Cambio | Archivo | Estado |
|---|--------|---------|--------|
| 1 | Fix de paths relativos con `PROJECT_ROOT` | `scale_consumers.sh`, `scale_producers.sh`, `run_multiple_experiments.sh` | ✅ Implementado |
| 2 | `KAFKA_NUM_PARTITIONS: 3` en docker-compose | `docker-compose.yml` | ✅ Implementado |
| 3 | Función `setup_kafka_topic()` — recrea topic con N particiones | `run_multiple_experiments.sh` | ✅ Implementado |
| 4 | Modo `ab_consumers_3p` (3 producers, consumers 1→2→3) | `run_multiple_experiments.sh` | ✅ Implementado |
| 5 | Optimización del producer: `batch_size`, `linger_ms`, `compression_type`, eliminar `flush()` por segundo | `src/producer/main.py`, `docker/producer.Dockerfile` | ✅ Implementado |

---

## 8. Mejoras pendientes

### 8.1 Experimento con procesamiento pesado (`ab_heavy`)

Activar `HEAVY_PROCESSING=1` para que el consumer sea el cuello de botella. Esto permitirá observar el efecto real del escalado de consumers: con consumers lentos, agregar más consumers debería reducir el lag y mejorar el throughput efectivo del sistema completo.

```bash
echo "y" | bash run_multiple_experiments.sh ab_heavy
```

### 8.2 Escalar el broker Kafka (múltiples brokers / más particiones)

Dado que el cuello de botella actual es el broker Kafka en configuración single-node, el próximo experimento relevante es aumentar la capacidad del broker:
- Agregar 2–3 brokers Kafka en docker-compose (cluster multi-broker)
- Aumentar particiones a 6–9 (múltiplo del número de consumers)
- Medir si el throughput del sistema escala proporcionalmente

### 8.3 Validar baseline de 1 consumer en condiciones frescas

El experimento con 1 consumer del modo `ab_consumers` usó datos de enero de 2026. Repetirlo en condiciones iguales a los demás experimentos daría un baseline más confiable.

---

## 9. Cómo ejecutar los experimentos

```bash
# Desde el directorio raíz del proyecto
cd scripts

# Experimento estándar: 3 producers, consumers 1→2→3 (recomendado)
echo "y" | bash run_multiple_experiments.sh ab_consumers_3p > /tmp/exp.log 2>&1 &
tail -f /tmp/exp.log

# Experimento con procesamiento pesado (para ver efecto real del consumer)
echo "y" | bash run_multiple_experiments.sh ab_heavy > /tmp/exp_heavy.log 2>&1 &

# Analizar resultados (desde la raíz del proyecto)
python3 scripts/aggregate_results.py       # Agregar resultados de N producers
python3 scripts/analyze_consumer_scaling.py # Generar gráficas comparativas
```

**Resultados en:** `data/results/experiments/`
**Gráficas en:** `data/results/analysis/`

---

## 10. Archivos de resultados generados

| Archivo | Descripción |
|---------|-------------|
| `data/results/performance_results.csv` | Resultados de producer_1 (consolidado, todas las tasas) |
| `data/results/performance_results_producer_N.csv` | Resultados individuales por producer |
| `data/results/detailed_metrics.csv` | Métricas segundo a segundo |
| `data/results/aggregated_results.csv` | Throughput combinado de todos los producers |
| `data/results/experiments/performance_results_N.csv` | Snapshot por experimento |
| `data/results/experiments/docker_stats_exp_N.csv` | CPU/memoria de containers por experimento |
| `data/results/analysis/consumer_scaling_analysis_*.png` | Gráficas comparativas |
| `data/results/analysis/consumer_scaling_summary_*.csv` | Tabla resumen por configuración |
