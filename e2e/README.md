# Prototipo de extremo a extremo (comentario #2 del jurado)

Ejecuta la arquitectura híbrida tipo Lambda de la tesis con sus tres piezas conectadas:
sensor de borde del Objetivo 2 → Kafka y Spark Structured Streaming del Objetivo 1 →
lago Delta particionado por hora y PostgreSQL indexado del Objetivo 3, con W1–W5 sobre lo
ingerido. Especificación: `specs/prototipo_end_to_end.md`. Fecha de las corridas: 8-dic-2026.

> **Video real frente a simulado.** F4 usa **una cámara real** (`carros.mp4`, 2 059 cuadros
> a 30 fps, 68,6 s). F5a usa **cámaras simuladas**: el mismo video con otro `camera_id` y
> 2 s de desfase. F5b usa un **replay del histórico simulado** de Pereira (Objetivo 3). Ni F5a
> ni F5b son cámaras reales.

## 1. Equipo y distribución

| Componente | Dónde | Versión |
|---|---|---|
| Sensor de borde (YOLOv8m `best.pt` + ByteTrack + EasyOCR) | Host Windows 11, GPU NVIDIA RTX 4060 Ti 16 GB, venv del repo | Python 3.11.9, torch 2.1.2+cu121, ultralytics 8.1.3, easyocr 1.7.2, confluent-kafka 2.16.2 |
| Kafka (1 broker KRaft, 3 particiones, `LogAppendTime`) | Docker Desktop 29.5.3 (20 CPU, ~63 GB) | `apache/kafka:3.8.0` |
| Spark Structured Streaming (`local[*]`, 12 GB de driver) | Docker | `spark:3.5.8` + delta-spark 3.2.1 + conector Kafka 3.5.8 + JDBC 42.7.4 |
| PostgreSQL | Docker | `postgres:16-alpine` (puerto 127.0.0.1:5433) |
| Segunda opinión: worker OLMoCR (§6bis) | Host Windows (venv); el modelo corre en LM Studio en otro equipo de la red local | `allenai/olmocr-2-7b`, cliente `openai` 2.37.0 |

El borde (host con GPU) y la nube (contenedores) se comunican solo por Kafka en
`127.0.0.1:9092`. Todos los puertos están atados a 127.0.0.1; las credenciales
(`tesis:tesis`) son locales de desarrollo. Los datos de Kafka, el lago, los checkpoints y
PostgreSQL viven en volúmenes con nombre (`e2e_kafka_data`, `e2e_lake_data`, `e2e_pg_data`).
No se tocaron los contenedores, volúmenes ni puertos de los otros compose (`tesis-postgres`,
`streaming-infra`).

## 2. Arquitectura y evento v2

```
carros.mp4 a 30 fps ─► YOLOv8m + ByteTrack (cuadro a cuadro) ─► cierre de track (30 cuadros sin verse)
  ─► mejor recorte (conf·√área) ─► EasyOCR ─► normalize/is_valid_plate ─► evento v2 (JSON, sin imagen)
  ─► Kafka "plate-events" (clave camera_id) ─► Spark: from_json + marca de agua + dedup por event_id
  ─► foreachBatch: (1) Delta particionado por year/month/day/hour de capture_ts
                   (2) PostgreSQL `detections` vía JDBC (particionada por mes, índices del Obj. 3)
  ─► W1–W5 (analytics/workloads sin cambios): PostgreSQL y Spark sobre Delta con poda de particiones
```

Esquema del evento: `schema/plate_event_v2.json`. Spark añade `kafka_ts` (LogAppendTime),
`ingest_ts` (inicio del microlote), `lake_commit_ts`, `batch_id` y `year/month/day/hour`.
La tabla `e2e_batches` registra por microlote cuándo terminó la escritura en Delta y cuándo
quedó confirmada en PostgreSQL (`pg_commit_ts`, que es el `pg_loaded_ts` de cada evento).

## 3. Cómo reproducir

Requisitos: Docker, el venv del repo con `requirements.txt`, `runs/plate_train/weights/best.pt`
y `plate-detection/carros.mp4` (no versionados). Desde la raíz del repo, en Git Bash:

Las cifras de §6 (salvo §6bis) son de la serie `act_`, medida con el código actual y la
segunda opinión desactivada, en la sesión de Spark `act`. Así se reproduce (en una base que
ya tiene datos, Spark arranca con un checkpoint nuevo desde `latest`):

```bash
export SESSION_ID=act RUN_PREFIX=act_ MSYS_NO_PATHCONV=1
export CHECKPOINT_PATH=/data/checkpoints/plate_events_act \
       CORR_CHECKPOINT_PATH=/data/checkpoints/plate_corrections_act STARTING_OFFSETS=latest
(cd e2e && docker compose up -d kafka kafka-init postgres && docker compose up -d spark-stream)   # F0
bash e2e/scripts/run_e2e.sh f1                 # F1: sensor sin Kafka + comparación con el lote
python e2e/sensor/edge_sensor.py --run-id act_f2_fast_r1 --mode fast --camera-id 1001     # F2
python e2e/scripts/collect_run.py --run-id act_f2_fast_r1 --mode fast --n-cameras 1
bash e2e/scripts/run_e2e.sh f4 3               # F4: 3 corridas, 1 cámara real, --realtime
bash e2e/scripts/run_e2e.sh f5a "1 2 4 6 8"    # F5a: N cámaras simuladas en una GPU
OFFSET=8016000 bash e2e/scripts/run_e2e.sh f5b "100 1000 5000 7500 10000 25000 50000"
bash e2e/scripts/run_e2e.sh queries            # F3: W1–W5 sobre lo ingerido por la serie act_
bash e2e/scripts/run_e2e.sh outputs            # F6: tablas .tex y figuras SVG desde los CSV
bash e2e/scripts/run_e2e.sh down               # detiene contenedores (conserva volúmenes)
```

`RUN_PREFIX` antepone el prefijo a los `run_id` de f4/f5a/f5b y limita F3 a las filas de
esas corridas. `OFFSET=8016000` hace que el replay empiece donde terminó la serie anterior,
para no repetir detecciones del histórico. En una base vacía basta con `run_e2e.sh up` y
`RUN_PREFIX=act_`.

Segunda opinión con OLMoCR (§6bis). Con una base creada antes de esta funcionalidad, primero
se migra PostgreSQL y se reinicia Spark con un checkpoint nuevo que empieza en `latest`:

```bash
docker exec -i e2e-postgres psql -U tesis -d e2e < e2e/serving/migrate_second_opinion.sql
(cd e2e && SESSION_ID=so3 CHECKPOINT_PATH=/data/checkpoints/plate_events_so3 \
  CORR_CHECKPOINT_PATH=/data/checkpoints/plate_corrections_so3 STARTING_OFFSETS=latest \
  MSYS_NO_PATHCONV=1 docker compose up -d --force-recreate --no-deps spark-stream)
python e2e/second_opinion/olmocr_worker.py &        # worker asíncrono (LM Studio en la red local)
PREFIX=f4sov3 bash e2e/scripts/run_so.sh off "1 2 3"   # línea base en la misma sesión
PREFIX=f4sov3 bash e2e/scripts/run_so.sh 0.6 "1 2 3"   # umbral elegido
for t in 0.0 0.3 1.01; do PREFIX=f4sov3 bash e2e/scripts/run_so.sh $t 1; done   # barrido y cota superior
(cd e2e && MSYS_NO_PATHCONV=1 docker compose --profile batch run --rm spark-batch \
  /opt/spark/bin/spark-submit /e2e/serving/fold_corrections.py)   # plegado por lotes en el lago
touch e2e/private/so_worker.stop                     # detiene el worker
```

La URL de LM Studio está en `config/e2e.yaml` (`second_opinion.lmstudio_base_url`) o en
`LMSTUDIO_BASE_URL`; `plate-ocr/.env` no se lee ni se modifica.

`build_e2e_outputs.py` regenera todas las tablas y figuras solo con los CSV versionados
(sin placas). La línea base del Objetivo 2 se recalcula desde
`plate-ocr/data/refined/{predictions,reviewed}.csv`.

## 4. Archivos

| Ruta | Qué es |
|---|---|
| `docker-compose.yml` | Kafka + `kafka-init` (topic) + PostgreSQL + `spark-stream`; `spark-batch` (perfil `batch`) |
| `config/e2e.yaml` | Rutas, productores, cámaras (lat/lon ficticias en Pereira), tasas de F5 |
| `schema/plate_event_v2.json` | Evento v2 |
| `sensor/edge_sensor.py` | F1: sensor de borde (importa `plate-ocr/src/utils.py` y `ocr_engines.EasyOcrEngine`) |
| `sensor/replay_producer.py` | F5b: replay del histórico simulado a tasa fija |
| `streaming/Dockerfile`, `streaming/stream_to_lake.py` | F2: Kafka → Delta → PostgreSQL (adaptado de `streaming-infra/src/consumer/spark_processor.py`) |
| `serving/schema.sql` | Tabla `detections` (la del Obj. 3 más las columnas v2) y `e2e_batches` |
| `serving/run_workloads.py` | F3: W1–W5 en PostgreSQL y Spark (importa `analytics/workloads`) |
| `serving/lake_count.py`, `serving/relabel_lake.py` | Conteo del lago por corrida; reetiquetado (ver §7) |
| `scripts/run_e2e.sh` | Orquestación F0–F6 |
| `scripts/collect_run.py` | Cruza las marcas del host y de la VM y escribe los CSV de cada corrida |
| `scripts/f1_check.py`, `scripts/sample_resources.py`, `scripts/rename_run.py` | Aceptación de F1, muestreo de `docker stats`/`nvidia-smi`, renombrado de corridas |
| `build_e2e_outputs.py` | CSV → `results/tables/*.tex` (booktabs) y `results/figures/*.svg` |
| `second_opinion/olmocr_worker.py` | Worker asíncrono: `ocr-second-opinion` → OLMoCR (importa `ocr_engines.build_engines`) → `plate-corrections` |
| `second_opinion/collect_so.py` | Cierra una corrida con segunda opinión: exactitud antes/después y latencia hasta la corrección |
| `serving/migrate_second_opinion.sql` | Migración idempotente de PostgreSQL (columnas `plate_online`, `plate_source`, `so_*`, tabla `plate_corrections`) |
| `serving/fold_corrections.py` | Plegado por lotes de las correcciones en la tabla Delta principal (MERGE por `event_id`) |
| `scripts/run_so.sh` | Corridas F4 con segunda opinión (línea base, umbral, barrido) |

Resultados:

| Ruta | Contenido | ¿Versionado? |
|---|---|---|
| `results/runs.csv` | Una fila por corrida (columnas del spec, §7) | sí |
| `results/queries.csv` | W1–W5 (columnas de `analytics/results/results.csv`; placas sustituidas por seudónimos en `preview`) | sí |
| `results/raw/events_<run>.csv` | Una fila por evento con las columnas del spec (en replay, muestra 1/100) | **no** (placas reales) |
| `results/raw/events_<run>_anon.csv` | El mismo archivo con placa → seudónimo HMAC, más columnas auxiliares | sí |
| `results/raw/sensor_<run>_cam<id>.csv` | Detalle del sensor por track (lectura OCR cruda) | **no** |
| `results/raw/sensor_runs.csv`, `replay_runs.csv` | Resumen por sensor o replay (fps, atraso, tasa) | sí |
| `results/raw/accuracy.csv`, `clock_offsets.csv`, `replay_population.csv` | Exactitud de extremo a extremo, desfase de relojes, percentiles sobre todas las filas del replay | sí |
| `results/raw/batches_s1.csv`, `progress_s1.csv` | Microlotes y progreso de la sesión `s1` (serie anterior, §7.14) | sí |
| `results/raw/resources_<run>.csv` | `docker stats` y `nvidia-smi` cada ~1–2 s | sí |
| `results/raw/f1_check_<run>.csv`, `f3_acceptance.csv`, `lake_counts.csv` | Aceptación de F1 y F3, filas del lago por corrida | sí |
| `results/raw/second_opinion_<run>.csv` | Detalle del worker OLMoCR por recorte (lecturas) | **no** |
| `results/raw/so_events_<run>_anon.csv` | Segunda opinión por evento, sin placas (correcto antes/después, CER, latencias) | sí |
| `results/raw/so_runs.csv`, `so_sensor_runs.csv`, `fold_corrections.csv` | Agregados de la segunda opinión por corrida y del plegado | sí |
| `results/raw/batches_so*.csv`, `progress_so*.csv` | Microlotes y progreso de las sesiones de Spark de la segunda opinión | sí |
| `results/raw/batches_act.csv`, `progress_act.csv` | Microlotes y progreso de la sesión `act` (la de las tablas de §6) | sí |
| `pre_resultados/` | Copia de `queries.csv`, `runs.csv`, tablas, figuras y agregados **antes** de la serie `act_` (código anterior). Solo como evidencia de la comparación de §7.14; no la genera el código actual | sí |
| `private/` | Recortes, clave del seudónimo, temporales del worker | **no** |

## 5. Métricas y relojes

Latencias por evento (ms), como en el spec: visión `ocr_done − capture` (desglosada en espera
de cierre del track `close − capture` y OCR `ocr_done − close`), envío `kafka_ack − emit`,
mensajería + Spark `ingest − emit`, persistencia `lake_commit − ingest`, servicio
`pg_loaded − lake_commit` y total `pg_loaded − capture`. En el replay no hay visión y el
total es `pg_loaded − emit`.

El sensor y el replay usan el reloj del host (Windows); Kafka, Spark y PostgreSQL usan el de
la VM de Docker. El desfase se estima en cada corrida a partir del `LogAppendTime` del broker
(como en NTP: `broker − (emit + ack)/2`, con los eventos de menor ida y vuelta). En la serie
`act_` quedó entre −0,3 y +4,1 ms (entre −0,3 y +5,4 ms con todas las corridas,
`clock_offsets.csv`) y se resta en las etapas que cruzan de un reloj al otro.
Se vio un salto del reloj de la VM al arrancar Docker (la VM marcó +5 h y luego se
resincronizó), así que en otro equipo esta corrección es necesaria.

## 6. Resultados

(Las cifras salen de los CSV; las tablas `.tex` las genera `build_e2e_outputs.py`. Todas las
de esta sección, salvo §6bis, son de la serie `act_`: código actual, segunda opinión
desactivada, sesión de Spark `act`, 8-dic-2026 entre 20:35 y 21:30 UTC. La comparación con
la serie anterior está en §7.14.)

### F1. Sensor en flujo frente al pipeline por lotes
`f1_check_f1_fast_nokafka_v2.csv` (sensor actual): 27 eventos para 27 tracks de
`tracks.csv`, con el mismo cuadro del mejor recorte, la misma caja y la misma confianza en
los 27, y las 27 lecturas iguales a las de EasyOCR en `predictions.csv`.

### F2. Pérdidas y duplicados
En todas las corridas de la serie (F2, F4, F5a y F5b; 5 916 000 eventos de replay y 675 de
video, hasta 3 000 000 en una corrida), los eventos emitidos son iguales a los confirmados por
Kafka, a las filas en Delta y a las filas en PostgreSQL: **0 pérdidas y 0 duplicados**
(`tab_e2e_conteos.tex`).

### F4. Una cámara real en tiempo real (3 corridas, 81 eventos)
Ver `tab_e2e_latencias_f4.tex`, `tab_e2e_f4_corridas.tex` y `fig_e2e_latencias_f4.svg`.
Mediana / p95 / máximo, en ms, con las tres corridas juntas:

| Etapa | Mediana | p95 | Máx. |
|---|---:|---:|---:|
| Espera de cierre del track | 1 349 | 5 550 | 12 566 |
| OCR (cola + EasyOCR) | 71 | 139 | 146 |
| Visión total | 1 421 | 5 560 | 12 590 |
| Envío a Kafka | 16 | 24 | 83 |
| Mensajería + Spark | 25 | 2 179 | 3 333 |
| Persistencia Delta | 1 026 | 2 725 | 3 654 |
| Servicio PostgreSQL | 105 | 129 | 147 |
| **Total captura → PostgreSQL** | **2 961** | **7 167** | **14 820** |

Por corrida, el total da mediana / p95 de 2 753 / 5 942 ms (r1), 4 550 / 7 581 ms (r2) y
2 683 / 5 918 ms (r3). La escritura Delta más lenta de un microlote fue de 2,4 s, 3,7 s y
2,3 s, respectivamente. El máximo de cada corrida (13,7–14,8 s) es el del track que más tarda
en cerrarse (la espera de cierre llega a 12,6 s), no de la nube.

Exactitud de extremo a extremo (placa guardada en PostgreSQL frente a `reviewed.csv`), igual
en las 3 corridas: **16/27 = 0,593**, **10/21 legibles = 0,476**, **CER = 0,272** (0,349 sobre
las 21 legibles). Es la misma cifra que EasyOCR por lotes en el Objetivo 2 (0,593 / 0,476 /
0,272): **la integración no degrada la exactitud**. Los 27 tracks coinciden con el lote en
`track_id` y en el cuadro del mejor recorte (`accuracy.csv`, `same_best_frame = 27`).

### F5a. N cámaras SIMULADAS en una GPU (mismo video)
`tab_e2e_escala_video.tex` y `fig_e2e_escala_video.svg`:

| N | fps mín. | Inferencia (ms/cuadro) | Atraso p95 (ms) | Total p50 / p95 (ms) | GPU % | Eventos (perd./dup.) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 30,0 | 16,1 | 19 | 2 687 / 5 936 | 34 | 27 (0/0) |
| 2 | 30,0 | 17,2 | 22 | 3 022 / 7 068 | 36 | 54 (0/0) |
| 4 | 30,0 | 29,8 | 71 | 3 813 / 8 472 | 68 | 108 (0/0) |
| 6 | 21,8 | 44,4 | 26 043 | 19 500 / 33 358 | 78 | 162 (0/0) |
| 8 | 17,2 | 56,1 | 50 502 | 33 653 / 57 070 | 81 | 216 (0/0) |

**Primer cuello de botella del borde:** una RTX 4060 Ti sostiene los 30 fps con hasta
4 cámaras. Con 6 baja a 21,8 fps y el atraso crece sin límite: el sensor no descarta cuadros
y llega a ir 26 s detrás del video al final (50 s con 8). La exactitud se mantiene en 0,593
por cámara en todas las N, porque no se pierden cuadros.

### F5b. Replay del histórico SIMULADO a tasas crecientes (60 s por tasa)
`tab_e2e_escala_replay.tex` y `fig_e2e_escala_replay.svg`. Las latencias se calculan sobre
todas las filas de cada corrida (SQL en `replay_population.csv`). Cada tasa usa un tramo
distinto del histórico, a partir de la fila 8 016 000 (2026-05-08 07:49 a 2026-05-09 01:21 UTC):

| Objetivo (ev/s) | Confirmada por Kafka | Escrita en PG | p50 (ms) | p95 (ms) | Máx. (ms) | Perd./Dup. |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 | 98 | 1 151 | 2 380 | 2 839 | 0/0 |
| 1 000 | 1 000 | 958 | 1 157 | 2 483 | 3 239 | 0/0 |
| 5 000 | 5 000 | 4 851 | 1 381 | 2 679 | 3 192 | 0/0 |
| 7 500 | 7 500 | 7 263 | 1 488 | 2 900 | 3 510 | 0/0 |
| 10 000 | 10 000 | 9 736 | 1 807 | 3 422 | 4 360 | 0/0 |
| 25 000 | 24 999 | 19 933 | 32 260 | 45 729 | 48 732 | 0/0 |
| 50 000 | 42 053 | 25 713 | 56 638 | 62 712 | 64 449 | 0/0 |

**Primer cuello de botella de la nube:** el `foreachBatch` de Spark, que lee de Kafka,
deduplica, escribe en Delta y carga por JDBC en secuencia. Hasta 10 000 ev/s la latencia es
estable (p95 ≤ 3,4 s) y lo escrito sigue a lo emitido. Con 25 000 ev/s aparece una cola que
no se vacía dentro de la corrida (p95 de 45,7 s), y lo escrito se satura en 19 900–25 700
ev/s entre 25 000 y 50 000 ev/s. En los 20 microlotes de más de 20 000 filas
(`f5b_batch_phases.csv`), la fase de lectura, deduplicación y Delta procesa una mediana de
~55 000 filas/s y la fase JDBC ~57 000 filas/s; juntas dan una mediana de ~27 700 filas/s por
lote, que es el techo que se observa. El contenedor de Spark no se satura de CPU: su p95 es de
4,0–4,2 núcleos de 20 a 25 000 y a 50 000 ev/s (`resources_act_f5b_*.csv`), lo que cuadra con
las 3 particiones de Kafka (3 tareas) y con las esperas de escritura. A 50 000 ev/s el
productor tardó 11,3 s más en vaciar su cola, por eso Kafka confirmó 42 053 ev/s de media.

### F3. W1–W5 sobre lo ingerido
Ver `tab_e2e_consultas.tex` y `results/queries.csv`. Solo filas de la serie `act_`, con los
límites de tiempo exactos de esas corridas (`RUN_PREFIX=act_`): `video` (675 filas del sensor
real en F2, F4 y F5a, 20:37–20:56 UTC) y `replay` (5 916 000 filas del histórico simulado
re-emitido en F5b, 2026-05-08 07:49:12 a 2026-05-09 01:21:19 UTC). La escala `replay` incluye
además 102 filas de la serie anterior con el mismo segundo de frontera (07:49:12): el histórico
se cortó por número de fila y hay empates de `timestamp` (5 916 102 filas en total,
`f3_acceptance.csv`). Aceptación: W3 devuelve la trayectoria de una placa leída del video
(25 detecciones en 8 cámaras simuladas) y W4 dispara con la misma placa en cámaras distintas
en menos de 120 s (422 filas en la escala `video`).

Tiempo mediano de 3 repeticiones tras un calentamiento (Spark `local[*]` con 20 núcleos y
PostgreSQL 16, ambos en Docker en este Windows; el job de streaming estaba detenido):

| Carga | Video: PG | Video: Spark | Replay (5,9 M): PG | Replay (5,9 M): Spark |
|---|---:|---:|---:|---:|
| W1 conteo por cámara y hora | 0,6 ms | 674 ms | 0,60 s | 1,03 s |
| W2 histograma de velocidad | 0,4 ms (sin datos de velocidad) | 499 ms | 0,43 s | 0,75 s |
| W3 trayectoria de una placa | 0,4 ms | 337 ms | 0,8 ms | 1,08 s |
| W4 misma placa en < 120 s | 1,6 ms | 460 ms | 11,9 s | 1,89 s |
| W5 itemsets (PG self-join / Spark FP-Growth) | 0,9 ms | 818 ms | 188,6 s | 103,8 s |
| W5 control: self-join en Spark | — | 477 ms | — | 31,6 s |

La división de trabajo de la capa de servicio se sostiene sobre lo ingerido: PostgreSQL
indexado responde en milisegundos la consulta operativa W3 (y en esta escala también W1 y W2),
y Spark con poda gana en W4 y en W5, tanto con FP-Growth como con el *self-join*. Estos tiempos
son de este equipo y no se comparan número a número con el benchmark del Objetivo 3 (Mac mini
M4, otro volumen y otra configuración).

Frente a la serie anterior (`pre_resultados/queries.csv`, 8 016 000 filas en 24 h, con el job
de streaming encendido): W1 y W2 en PostgreSQL bajaron de 2,58 / 1,79 s a 0,60 / 0,43 s, por
lo que Spark ya no gana W1 ni W2 en el replay; y W5 con FP-Growth bajó de 279,4 s a 103,8 s,
por lo que Spark pasa a ganar W5 (antes PostgreSQL, 221,8 s). Causas probables: un volumen
26 % menor y un tramo de 17,5 h en lugar de 24 h (FP-Growth y el *self-join* crecen más que
linealmente con las transacciones), y que esta vez el streaming no competía por CPU. Una
primera ejecución de F3 de esta serie, con el streaming encendido y la escala redondeada a
horas completas (6 194 130 filas, 278 130 de la serie anterior), ya daba W5 en Spark por
delante (143,7 s frente a 177,2 s en PostgreSQL); se descartó por mezclar series y se conserva
en `private/queries_act_horas_completas.csv` (no versionado). En W5 el ganador depende del
volumen (en el Objetivo 3, FP-Growth y PostgreSQL se cruzan en ≈ 7,9 M filas); aquí las dos
series quedan a uno y otro lado de esa cifra, pero en otro equipo y con otra configuración,
así que no se usa como confirmación de ese cruce.

## 6bis. Segunda opinión asíncrona con OLMoCR (video real, 1 cámara, tiempo real)

Implementa la parte opcional de la sección 5.1 del spec: «EasyOCR en línea + OLMoCR como
segunda opinión asíncrona». Todo lo de esta sección es **video real** (`carros.mp4`, cámara
1001, `--realtime`). Tablas: `tab_e2e_segunda_opinion.tex`,
`tab_e2e_segunda_opinion_latencia.tex` y `tab_e2e_segunda_opinion_aplicador.tex`. Figura:
`fig_e2e_segunda_opinion.svg`. Datos: `so_runs.csv` y `so_events_<run>_anon.csv`.

**Flujo.**
```
sensor (EasyOCR) ──evento v2──► plate-events ──► Spark ──► Delta + PostgreSQL      (ruta en línea, sin cambios)
   └─ si placa inválida/vacía o confianza < umbral:
      recorte PNG en base64 ──► ocr-second-opinion (retención 1 h)
                                   └─► worker OLMoCR (LM Studio, otro equipo de la LAN)
                                         └─► plate-corrections ──► Spark (2.ª consulta) ──► tabla plate_corrections (upsert por event_id)
                                                                     └─ hilo aplicador: UPDATE detections (PG, cada 0,5 s)
                                                                                        + append a la tabla Delta plate_corrections (cada 5 s)
                                                                     fold_corrections.py (por lotes): MERGE en plate_events
```

- **Regla de derivación** (en el sensor): se deriva si `plate_valid = False` (lectura vacía o
  inválida) o si `ocr_confidence < umbral`. Con un umbral > 1 se derivan todos los recortes.
- **Regla de corrección**: si OLMoCR devuelve una placa válida, esa pasa a ser la vigente
  (`plate_source = olmocr`). Si no, se conserva la de EasyOCR (`online_kept`). Siempre se guardan
  la lectura original (`plate_online`) y la de OLMoCR (`so_plate`, `so_valid`, `so_latency_ms`).
- **Motor**: `ocr_engines.build_engines` con el bloque `ocr.olmocr` de `config_ocr.yaml`
  (`allenai/olmocr-2-7b`, `max_tokens` 256, `timeout_s` 60, `max_retries` 2, temperatura 0),
  igual que en el Objetivo 2. Corre en LM Studio, en otro equipo de la red local del usuario.
- **Upsert por `event_id`**: en PostgreSQL es un `UPDATE … FROM plate_corrections`, con índice
  en `event_id`. En el lago, la corrección se añade a una tabla Delta aparte y
  `fold_corrections.py` la pliega por lotes en `plate_events` (130 correcciones en 18,7 s,
  `fold_corrections.csv`).

**Umbral elegido: 0,6.** Barrido (`tab_e2e_segunda_opinion.tex`):

| Configuración | Derivados | Exact. (27) | Exact. (21) | CER (27) |
|---|---:|---:|---:|---:|
| EasyOCR solo (Obj. 2, por lotes) | — | 0,593 | 0,476 | 0,272 |
| OLMoCR solo (Obj. 2, por lotes) | — | 0,778 | 0,714 | 0,086 |
| Sin segunda opinión (3 corridas) | 0 | 0,593 | 0,476 | 0,272 |
| Umbral 0,0 (solo inválidas/vacías) | 12/27 (44 %) | 0,704 | 0,619 | 0,105 |
| Umbral 0,3 | 19/27 (70 %) | 0,778 | 0,714 | 0,074 |
| **Umbral 0,6 (3 corridas)** | **72/81 (89 %)** | **0,815** | **0,762** | **0,068** |
| Todos los recortes (cota superior) | 27/27 (100 %) | 0,815 | 0,762 | 0,068 |

Con 0,6 se llega a la misma exactitud que mandando todos los recortes, con 11 % menos llamadas.
Las tres corridas dieron lo mismo: 22/27 y 16/21. Se pasa de 0,593/0,476 (EasyOCR solo) a
0,815/0,762, por encima de OLMoCR solo en el Objetivo 2 (0,778/0,714), porque OLMoCR solo
reemplaza cuando su lectura es válida. En cada corrida con umbral 0,6 OLMoCR reemplazó 17
lecturas: arregló 6 y no empeoró ninguna (`replaced_broke = 0` en todas las corridas). Si
OLMoCR se usara siempre, incluso cuando devuelve vacío, el resultado sería el mismo
(`acc27_override` en `so_runs.csv`). El umbral se eligió sobre los mismos 27 recortes con
que se evalúa: con un video tan pequeño no hay conjunto aparte para validarlo.

**Latencia en línea: no cambia con el aplicador final (v3).** Mediana / p95 de captura →
PostgreSQL: 2 926 / 6 815 ms sin segunda opinión (3 corridas, 81 eventos) y 2 828 / 6 711 ms con
umbral 0,6 (3 corridas). Con las 6 corridas con segunda opinión: 2 800 / 6 664 ms. La diferencia
cabe en la variación entre corridas sin segunda opinión (medianas de 2 829 a 3 109 ms).

**Latencia hasta la corrección** (captura → corrección aplicada en PostgreSQL, umbral 0,6,
72 recortes derivados): mediana **3 157 ms**, p95 **7 066 ms**, máximo **14 828 ms**. La cola
larga es la misma que en la ruta en línea, porque la corrección parte del mismo cierre de
track. OLMoCR por recorte, con la ida y vuelta por la red local (130 solicitudes de v3): media
369 ms, mediana 250 ms, p95 991 ms, máximo 1 026 ms. La espera máxima en la cola del worker fue
de 40 ms. **0 errores, 0 reintentos y 0 timeouts** en las 311 solicitudes de la sesión, incluidas
la prueba y v1/v2. En el lago, la corrección queda añadida una mediana de 2,9 s después de
PostgreSQL (máximo 5,4 s).

**Cota superior (mandar todos los recortes).** Es la corrida «todos»: 100 % derivado, la misma
exactitud que con 0,6 y una latencia de corrección de 3 357 / 6 328 / 14 216 ms. La capacidad
de un worker en serie se puede estimar, pero **no se midió**: con la media de 369 ms por
recorte atiende unos 2,7 recortes/s. Con 0,39 eventos/s por cámara (27 en 68,6 s), eso alcanza
para unas 7 cámaras si se derivan todos los recortes y unas 7,7 con el 89 %. Más allá de eso
la cola crece. Escalar exige más instancias de LM Studio o workers en paralelo.

**Tres versiones del aplicador** (`tab_e2e_segunda_opinion_aplicador.tex`). Las primeras
versiones aplicaban la corrección con un `MERGE` en la tabla Delta principal dentro del mismo
job de streaming, y eso frenaba la ruta en línea:

| Aplicador | Corridas sin / con 2.ª op. | Sin 2.ª op. p50 / p95 (ms) | Con 2.ª op. p50 / p95 (ms) |
|---|---|---:|---:|
| v1: `MERGE` cada 0,5 s en el job, mismo pool | 3 / 4 | 2 726 / 6 657 | 3 914 / 15 605 |
| v2: `MERGE` cada 15 s, pool FAIR, poda | 3 / 3 | 2 788 / 6 684 | 3 282 / 14 045 |
| **v3: append a otra tabla Delta + plegado por lotes** | 3 / 6 | 2 926 / 6 815 | 2 800 / 6 664 |

En v1 y v2, cada `MERGE` tardaba hasta ~16 s y coincidía con escrituras Delta de la ruta en
línea de hasta 14,9 s (`batches_so2.csv`, lote 202). Además fallaba a menudo con
`ConcurrentAppendException`, porque los appends de la ruta en línea tocaban la misma partición
horaria. v3 evita escribir en la tabla principal desde el streaming. Las corridas v1
(`f4so_*`, sesión `so1`) y v2 (`f4sov2_*`, sesión `so2`, interrumpida tras 3 corridas con
umbral 0,6) se conservan como evidencia. Las tablas principales usan solo v3 (`f4sov3_*`,
sesión `so3`).

## 7. Desviaciones del spec (y por qué)

1. **Kafka 3.8.0 en KRaft** (`apache/kafka`) en vez de `confluentinc/cp-kafka:latest` con
   Zookeeper: `latest` ya no trae Zookeeper y la imagen no estaba en el equipo. Mismo número
   de particiones (3) y un solo broker. El topic usa `message.timestamp.type=LogAppendTime`
   para medir el desfase de relojes.
2. **Spark 3.5.8** (la imagen del Objetivo 3) en vez de bitnami 3.5.0, en `local[*]` dentro
   de un contenedor y no en clúster.
3. **Una sola consulta con `foreachBatch`** (Delta y luego JDBC) en lugar de las 4 consultas
   del Objetivo 1. Así cada fila lleva la marca de fin de escritura en el lago y el microlote
   registra cuándo quedó visible en PostgreSQL. La deduplicación es por `event_id` (dentro de
   una marca de agua de 2 min sobre el timestamp del broker, estado en RocksDB) y protege de
   reenvíos. **No** se aplicó la deduplicación semántica (placa, cámara, ventana) que menciona
   el spec: habría alterado el conteo frente a `tracks.csv`. Tampoco se implementaron alertas
   W4 en streaming; W4 corre por lotes.
4. **`kafka.fetch.min.bytes` por defecto (1 byte)** en vez de 1 MB del Objetivo 1, que suma
   hasta 500 ms de espera por lectura a tasas bajas. `maxOffsetsPerTrigger` = 500 000, igual
   que en el Obj. 1.
5. **Evento v2 con dos campos extra**: `run_id` (para contar por corrida) y `source`
   (`video`/`sim_replay`), además de los campos del Obj. 3 (`speed_kmh`, `vehicle_type`, …),
   que solo llegan en el replay. El sensor de video no mide velocidad ni tipo, así que **W2 no
   tiene sentido en la escala `video`** (devuelve un solo grupo nulo).
6. **Cierre del track** con 30 cuadros sin verse (= `track_buffer` de ByteTrack a 30 fps).
   Una caja por debajo de `min_pixels` mantiene vivo el track aunque no compita por mejor
   recorte. Con la primera versión del sensor (`f1_fast_nokafka`), el track 47 se partió en
   dos eventos (28 eventos para 27 tracks). Se corrigió y la versión final da 27/27
   (`f1_fast_nokafka_v2`).
7. **En modo `--realtime` no se descartan cuadros**, para que la salida sea equivalente al
   lote. Si el procesamiento se atrasa, el atraso entra en la latencia (es lo que pasa en
   F5a con N ≥ 6). Una cámara real descartaría cuadros.
8. **Replay**: el `capture_ts` es el timestamp del histórico simulado (2026-05-07 a 2026-05-09), para
   que W1–W5 tengan sentido; por eso su latencia se mide desde `emit_ts`. Cada tasa usa un
   tramo contiguo distinto del histórico, sin repetir detecciones. Se registran todas las
   confirmaciones de Kafka y, de 1 de cada 100 eventos, todas las marcas en el CSV por evento.
   Los percentiles del replay se calculan por SQL sobre todas las filas.
9. **Corridas `pre_*`**: las primeras F4 y F5a (`pre_f4_rt_r1..3`, `pre_f5a_cam1/2/4/8`) se
   hicieron con el listener externo de Kafka anunciado como `localhost`. En Windows,
   `localhost` resuelve primero a `::1` y librdkafka perdía ~2 s por intento IPv6 fallido: un
   evento tardó 7,3 s en confirmarse. Se cambió a `127.0.0.1`, se repitieron F4 y F5a (con
   N = 6 añadido) y las corridas previas se conservan renombradas como evidencia
   (`scripts/rename_run.py`, `serving/relabel_lake.py`). Al reutilizar los `run_id`, la
   primera recolección de las nuevas corridas contó filas de las viejas. Se reetiquetaron en
   PostgreSQL y en Delta y se volvió a recolectar; las cifras de arriba son las de esa segunda
   recolección. Esas corridas tampoco entran en las tablas y figuras actuales, que usan solo
   la serie `act_` (§7.14).
10. **OLMoCR como segunda opinión: se hizo después** (§6bis). En la primera sesión LM Studio no
    respondía en `localhost:1234`; luego se usó la instancia de otro equipo de la red local del
    usuario (`100.105.94.89:1234`), con el mismo modelo y los mismos parámetros del Objetivo 2.
12. **Excepción a «solo metadatos» en la segunda opinión.** El recorte de los eventos derivados
    viaja en base64 por un topic aparte, `ocr-second-opinion`, con retención de 1 h. Así el worker
    no necesita compartir disco con el sensor y puede correr en otro equipo. El topic principal
    `plate-events` sigue sin imágenes. Todo corre en la red local del usuario, y el video lo grabó
    él. Lo publicable (CSV `_anon`, tablas, figuras, este README) sigue sin placas ni recortes.
13. **Archivos reconstruidos.** En la sesión de la segunda opinión, `docker-compose.yml`,
    `config/e2e.yaml`, `schema/plate_event_v2.json`, `streaming/Dockerfile`,
    `streaming/stream_to_lake.py`, `serving/schema.sql` y `sensor/edge_sensor.py` se
    reescribieron o editaron sobre la versión que había en disco (la carpeta de OneDrive mostró
    estados intermedios). Se mantuvieron las interfaces que usan `collect_run.py`, `run_e2e.sh` y
    `build_e2e_outputs.py`: columnas, variables de entorno y `127.0.0.1:9092`. Se volvió a correr
    F1 con el sensor resultante (`f1_fast_nokafka_v2`) y salió igual: 27/27 con el mismo cuadro,
    la misma caja y la misma lectura. Las corridas F2–F5 y F3 originales se hicieron con la
    versión anterior de esos archivos; por eso se repitieron con el código actual (§7.14). En
    la sesión de la repetición, `schema/plate_event_v2.json` y `streaming/Dockerfile` volvieron
    a quedar reescritos sobre lo que había en disco (mismo síntoma de OneDrive); el Dockerfile
    tiene las mismas versiones de este README y al esquema se le devolvió el campo
    `so_requested` que emite el sensor actual. La imagen `e2e-spark:3.5.8` de la serie `act_` se
    construyó con ese Dockerfile. En esa misma sesión, una prueba del sensor sobrescribió los
    CSV locales (no versionados) `sensor_f1_fast_nokafka*_cam1001.csv`; se volvió a correr F1
    con el sensor actual (27/27, `f1_check_f1_fast_nokafka_v2.csv`).
14. **Serie `act_`: F2, F4, F5 y F3 repetidos con el código actual.** Con la segunda opinión
    desactivada (configuración base), en una sesión nueva de Spark (`act`, checkpoint propio,
    `STARTING_OFFSETS=latest`) y con `run_id` nuevos (`act_*`), para no mezclar filas con las
    series anteriores en PostgreSQL ni en Delta. El replay empezó en la fila 8 016 000 del
    histórico, donde terminó la serie anterior. F3 se limita a las filas `act_` (límites de
    tiempo exactos de esas corridas; ver §6, F3). La serie anterior se conserva: sus CSV
    crudos siguen en `results/raw/` con sus `run_id` (sin prefijo y `pre_`), y sus tablas,
    figuras, `queries.csv` y agregados se copiaron a `pre_resultados/`. Cambios mínimos de
    código para esto: `RUN_PREFIX` en `run_e2e.sh` y en `serving/run_workloads.py`, la
    selección de la serie y de la sesión en `build_e2e_outputs.py` (`CUR`, `SESSION`) y 8 GB de
    driver para `lake_count.py` en `collect_run.py` (con 22 M filas en el lago, 1 GB daba
    `OutOfMemoryError`). No hay funcionalidades nuevas. Diferencias notables frente a la serie
    anterior (código anterior, sesión `s1`):

    | Medida | Anterior | `act_` |
    |---|---:|---:|
    | F4, total p50 / p95 (ms, 81 eventos) | 2 728 / 48 302 | 2 961 / 7 167 |
    | F4, mensajería + Spark p95 (ms) | 20 835 | 2 179 |
    | F5a, N = 4: total p95 (ms) | 26 488 | 8 472 |
    | F5a, N = 6: fps mín. | 22,7 | 21,8 |
    | F5b, 7 500 ev/s: p95 (ms) | 38 527 (serie b) | 2 900 |
    | F5b, 10 000 ev/s: p95 (ms) | 38 835 / 36 360 (b) | 3 422 |
    | F5b, 25 000 ev/s: escrita (ev/s) | 14 075 / 17 458 (b) | 19 933 |
    | F5b, 50 000 ev/s: escrita / confirmada por Kafka (ev/s) | 19 414 / 49 998 | 25 713 / 42 053 |
    | Microlotes < 1 000 filas con Delta > 5 s | 9 de 765 (máx. 31,7 s) | 2 de 473 (máx. 5,5 s) |

    **Causa probable:** las pausas de la escritura Delta (§8). En la serie anterior hubo
    episodios de microlotes de hasta 31,7 s que coincidieron con F4 r1, F5a N = 4 y F5b desde
    7 500 ev/s; en la serie `act_` solo dos microlotes pasaron de 5 s (el primero, con la JVM en
    frío, y uno a las 20:54:43 UTC). Sin esas pausas, la latencia es estable hasta 10 000 ev/s y
    el techo de escritura sube a 20–26 mil ev/s. La capacidad por microlote no cambió
    (mediana de ~27 600 filas/s antes y ~27 700 ahora en los lotes de más de 20 000 filas), lo
    que apunta a las pausas y no al código. El borde (F5a) da prácticamente lo mismo: el primer
    cuello de botella del borde sigue entre 4 y 6 cámaras por GPU. La caída de la tasa
    confirmada por Kafka a 50 000 ev/s (vaciado de 11,3 s de la cola del productor) no se vio
    antes y no se investigó; la hipótesis es contención de CPU en el host (Spark y PostgreSQL
    llegaron a ~4 núcleos cada uno). F4 r2 tuvo una mediana más alta (4 550 ms) que r1 y r3
    (~2 700 ms) sin pausas largas de Delta; queda como variación entre corridas.
11. **Anexo A y texto de la tesis: no se editaron** (lo hará otra sesión, por instrucción).

## 8. Limitaciones que la tesis debe declarar

- **Una sola cámara real** y un video corto (27 tracks). La escala con más cámaras (F5a) es
  el mismo video replicado, y la de tasas (F5b) es un replay del histórico simulado; ninguna
  sustituye un despliegue con cámaras reales.
- **Todo corre en un equipo** (borde y nube en el mismo host, con red local de Docker). No se
  midió una red WAN entre borde y nube.
- **Pausas intermitentes en la escritura Delta.** Aparecen por episodios y no en todas las
  sesiones. En la sesión `act` (la de §6), de los 473 microlotes pequeños (< 1 000 filas), con
  mediana de 954 ms, 20 pasaron de 3 s y 2 de 5 s (máximo 5,5 s; uno es el primer lote, con la
  JVM en frío; `delta_stalls.csv`, `delta_stalls_list.csv`). En la sesión anterior (`s1`,
  `pre_resultados/tables/delta_stalls*.csv`) hubo 9 de 765 por encima de 5 s, con un máximo de
  31,7 s y el contenedor de Spark casi sin CPU, y esas pausas dominaron el p95 de F4 y de F5b
  desde 7 500 ev/s (§7.14). No se identificó la causa. Las hipótesis probables son la E/S del
  disco virtual de Docker Desktop sobre Windows y los checkpoints del log de Delta. Son el
  primer punto a revisar (más particiones de Kafka, separar la carga a PostgreSQL del
  `foreachBatch`, almacenamiento nativo de Linux). La tesis debe declarar que la latencia del
  prototipo depende de ellas: con pausas, el p95 de F4 subió de ~7 s a ~48 s.
- **Spark en modo local y 3 particiones**: la capacidad de F5b (20–26 mil ev/s escritos en la
  serie `act_`; 14–19 mil en la anterior, con pausas) es la de esta configuración. No es
  comparable con el límite de aceptación del broker del Objetivo 1 (25 000 estable / ~52 000
  máximo), que mide solo la entrada a Kafka. Aquí Kafka confirmó 25 000 ev/s sin cola y, a
  50 000 ev/s objetivo, 42 053 ev/s de media.
- **La latencia de visión incluye la espera de cierre del track** (≥ 1 s a 30 fps), así que
  la latencia total no baja de ~2 s con este diseño de evento.
- **Mismo equipo, dos relojes**: host y VM de Docker, sincronizados por el sistema. El desfase
  medido (≤ 5,4 ms) se corrige en las etapas que cruzan relojes.
- **Seudónimos**: los `_anon.csv` usan HMAC-SHA256 con una clave local (`private/`). Siguen
  siendo datos seudonimizados, no anónimos, mientras exista la clave.
- El sensor no mide velocidad ni tipo de vehículo (W2 queda fuera de la escala `video`).
- **Segunda opinión**: el umbral (0,6) se eligió con los mismos 27 recortes con que se evalúa,
  sin un conjunto de validación aparte. Las cifras de exactitud son de un solo video. OLMoCR
  corrió en otro equipo de la red local, cuyo hardware no está caracterizado aquí. Su latencia
  (media de 369 ms) no se compara número a número con los 522,6 ms del Objetivo 2. La capacidad
  del worker (~7 cámaras) es una estimación, no una medición. En el lago, la placa corregida
  queda en una tabla aparte hasta el plegado por lotes; mientras tanto, la vista vigente del
  lago exige un *join* por `event_id`. PostgreSQL sí queda corregido en línea.
- **Reinicio de la consulta de correcciones**: al arrancar la sesión `so2` con un checkpoint
  nuevo desde `earliest`, se volvieron a aplicar las correcciones de `so1`, y eso sobrescribió su
  `corrected_pg_ts` en PostgreSQL. Las cifras de v1 salen de los CSV recolectados antes. La
  sesión `so3` arrancó desde `latest`.

## 9. Ley 1581

No se versionan placas reales, recortes ni cuadros (`.gitignore` de esta carpeta). Las
tablas, las figuras y `queries.csv` solo tienen agregados o seudónimos. Las figuras no
muestran placas.
