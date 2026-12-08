# streaming-infra — Objetivo 1: infraestructura de captura y procesamiento por flujos

Productores sintéticos de eventos de placa → **Kafka** (topic `plate-events`, 3 particiones, un broker) →
**Spark Structured Streaming** → **Delta Lake**, con una API FastAPI de consulta y Grafana/Loki para observabilidad.
Aquí está el código, los resultados crudos y los programas que producen las tablas y figuras del Objetivo 1 de la tesis.

```
EventGenerator (N productores) → Kafka "plate-events" → Spark Streaming (M consumidores) → Delta Lake → FastAPI
```

## Contenido

| Ruta | Qué contiene |
|---|---|
| `src/models/plate_event.py` | Esquema del evento (placa, marca temporal, confianza, latitud/longitud, `camera_id`). |
| `src/producer/` | Generador de eventos y driver del barrido de tasas (`python -m src.producer.main`). |
| `src/consumer/spark_processor.py` | Consumidor Spark: 4 flujos (eventos crudos y sospechosos a Delta, estadísticas por ventana, métricas en consola), `maxOffsetsPerTrigger` dinámico y modo `HEAVY_PROCESSING`. |
| `src/api/` | API FastAPI sobre las tablas Delta (`/api/v1/events/...`, `/api/v1/statistics/...`). |
| `docker-compose.yml`, `docker/`, `config/` | Zookeeper, Kafka, productor, consumidor, API, Thrift Server, Loki/Promtail/Grafana. |
| `scripts/run_multiple_experiments.sh` | Orquestador de los barridos (modos `ab_consumers_3p`, `ab_consumers`, `ab_producers`, `ab_heavy`). |
| `scripts/scale_producers.sh`, `scale_consumers.sh` | Lanzan N contenedores de productor / consumidor. |
| `scripts/build_obj1_outputs.py` | Genera los 4 CSV y las figuras de resultados a partir de `results/raw/`. |
| `scripts/build_arquitectura_outputs.py` | Genera diagramas y tablas de arquitectura en `docs/`. |
| `results/raw/` | Resultados crudos del barrido (ver abajo). |
| `results/*.csv`, `results/figures/` | Tablas y figuras que reporta la tesis. |
| `docs/` | Bitácora de experimentos (`EXPERIMENTOS.md`), LaTeX de metodología/resultados/análisis, diagramas y tablas. |

## Configuraciones del productor (B y C)

Se eligen con la variable `PRODUCER_PROFILE` (por defecto `C`):

| Parámetro | B (línea de base) | C (optimizada) |
|---|---|---|
| `batch_size` | 16 KB | 128 KB |
| `linger_ms` | 5 ms | 20 ms |
| Compresión | `snappy` | `lz4` |
| `flush()` sincrónico | una vez por segundo | eliminado (envío asincrónico) |

El resto de parámetros es común (`buffer_memory` 64 MB, `request_timeout_ms` 30 s, `max_block_ms` 60 s).

> **Nota de trazabilidad.** En el código original ambas configuraciones existieron en momentos distintos: B era la
> versión de la historia del proyecto y C la reemplazó en el mismo archivo. Para publicarlas juntas se agregó el
> selector `PRODUCER_PROFILE`; los valores de cada perfil son los mismos que se usaron en las corridas.

## Barrido experimental

- Tasas objetivo (eventos/s, total repartido entre los productores): 1, 10, 100, 500, 1 000, 5 000, 10 000, 20 000,
  25 000, 50 000 y 75 000; 60 s por tasa.
- 3 productores en paralelo × {1, 2, 3} consumidores en el mismo *consumer group* × configuraciones B y C.
- **Lag** = eventos que el productor no logró enviar en el intervalo (`Expected − Sent`); no es el rezago del consumidor.

### Reproducir

```bash
cd streaming-infra
make setup-directories                       # crea ./data/ con los permisos de cada servicio
docker compose build

cd scripts
echo "y" | PRODUCER_PROFILE=B bash run_multiple_experiments.sh ab_consumers_3p   # línea de base
echo "y" | PRODUCER_PROFILE=C bash run_multiple_experiments.sh ab_consumers_3p   # optimizada
```

Los productores escriben en `data/results/performance_results_producer_{1,2,3}.csv`. Para regenerar las tablas y
figuras de la tesis copie esos archivos a `results/raw/` y ejecute:

```bash
python scripts/build_obj1_outputs.py
```

## Resultados (`results/`)

| Archivo | Origen |
|---|---|
| `raw/performance_results_{1,2,3}consumers.csv` | Experimento B: total de los 3 productores por tasa, una corrida por número de consumidores (1-mar-2026). |
| `raw/performance_results_producer_{1,2,3}.csv` | Experimento C: resultados por productor (corridas `exp1/exp2/exp3_20260301`). |
| `exp_b_baseline.csv`, `exp_c_optimizado.csv` | Normalizados por `build_obj1_outputs.py`. |
| `comparison_b_vs_c.csv` | Comparación B vs C por tasa y número de consumidores. |
| `summary_obj1.csv` | Máximo aceptado, tasa de saturación y tasa de éxito a 75 000 ev/s. |

C se re-agrega desde los CSV por productor y no desde `aggregated_results.csv`, porque este último tenía filas
duplicadas del productor 3 en la corrida de 1 consumidor (ver `docs/EXPERIMENTOS.md`, sección 6.3).

Se verificó que `build_obj1_outputs.py` regenera los 4 CSV de `results/` **byte a byte** desde `results/raw/`.

Resumen (configuración C, 3 productores):

| Consumidores | Máx. aceptado (ev/s) | Tasa de saturación | Éxito a 75 000 ev/s |
|---|---|---|---|
| 1 | 52 455 | 50 000 | 70,1 % |
| 2 | 53 176 | 50 000 | 71,3 % |
| 3 | 55 454 | 50 000 | 74,2 % |

## Procesamiento pesado (`HEAVY_PROCESSING`)

Con `HEAVY_PROCESSING=1` cada microlote ejecuta un `count(*)` y duerme `HEAVY_SLEEP_MS` ms (200 por defecto), para
simular un consumidor costoso. Se usa en el modo `ab_heavy`; **no** se usó en el barrido reportado en la tesis.

## Lo que no se versiona

`data/` (volúmenes de Kafka, checkpoints de Spark, tablas Delta, logs de Grafana/Loki y temporales de Spark), que
se regenera al ejecutar. La contraseña de Grafana en `docker-compose.yml` es la de desarrollo local (`admin`).
