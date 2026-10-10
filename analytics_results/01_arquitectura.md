# Arquitectura del experimento: de la simulación a la comparación

> Objetivo 3 de la tesis — *Metodología big data para la gestión de cámaras en una
> ciudad inteligente*. Este documento describe el experimento completo: cómo se
> genera el dato sintético, cómo se almacena en los dos motores comparados
> (PostgreSQL y Apache Spark), qué cargas de trabajo (workloads) se evalúan y bajo
> qué metodología se mide. Los resultados y su interpretación están en
> [`02_analisis_resultados.md`](02_analisis_resultados.md).

![Arquitectura del experimento](figures/fig01_arquitectura.png)

---

## 1. Pregunta de investigación

¿Bajo qué condiciones de **volumen** y **tipo de consulta** conviene un sistema
gestor de bases de datos relacional (PostgreSQL) frente a un motor de procesamiento
distribuido (Apache Spark) para gestionar las detecciones de una red de cámaras de
una ciudad inteligente?

Para responderla se construye un dataset sintético realista, se ejecutan cinco
cargas de trabajo representativas sobre ambos motores y se mide el tiempo de
respuesta a lo largo de una **escalera de escalabilidad** (de 50 mil a 15 millones
de detecciones).

---

## 2. Simulación de tráfico (generación del dato)

El dataset **no** proviene de cámaras reales (no disponibles a esta escala ni por
privacidad), sino de un simulador de tráfico microscópico construido sobre la red
vial real de **Pereira, Risaralda, Colombia**. Código: `simulation/`.

### 2.1 Modelo de ciudad
- **Grafo vial**: se descarga de OpenStreetMap vía **OSMnx** (`network_type=drive`)
  y se cachea como GraphML (`simulation/city.py::load_city_graph`).
- Se conserva el **mayor componente fuertemente conexo** (LSCC) para garantizar que
  todo origen pueda alcanzar todo destino (`largest_strongly_connected_subgraph`).
- Cada arista se enriquece con `maxspeed_kmh`, `length_m` y `travel_time_s`.

### 2.2 Ubicación de cámaras
Las **500 cámaras** se colocan en los nodos de mayor **betweenness centrality**
(`place_cameras`), es decir, las intersecciones por donde pasan más rutas óptimas —
exactamente donde un planificador ubicaría cámaras de fotodetección.

### 2.3 Modelo de vehículo
Cada vehículo (`simulation/vehicles.py`) se genera con:
- **Ruta**: origen y destino aleatorios, camino más corto por `travel_time_s`.
- **Tipo**: `car` 78 % · `motorcycle` 18 % · `truck` 4 %.
- **Color**, **velocidad** uniforme en **[25, 60] km/h**.
- **Placa** con formato colombiano (`simulation/plates.py`): autos/camiones `ABC123`,
  motos `ABC12D`.
- **Probabilidad de completar ruta** ~ `Beta(8, 2)`: algunos vehículos **abandonan**
  la ruta antes de terminar (modela giros no planificados).

La simulación avanza por **ticks de `dt = 1 s`** con **2000–3000 vehículos
concurrentes**. Cuando un vehículo cruza un nodo con cámara, se emite un **evento de
detección** con 10 campos:

| Campo | Tipo | Descripción |
|---|---|---|
| `timestamp` | TIMESTAMPTZ | instante de la detección |
| `camera_id` | SMALLINT | cámara (0–499) |
| `plate` | TEXT | placa del vehículo |
| `vehicle_id` | BIGINT | id interno del vehículo |
| `node_id` | BIGINT | nodo del grafo |
| `edge_id` | TEXT | arista `u-v` por la que entró |
| `speed_kmh` | REAL | velocidad |
| `vehicle_type` | TEXT | car/motorcycle/truck |
| `vehicle_color` | TEXT | color |
| `heading_deg` | REAL | rumbo (0 = norte) |

### 2.4 Escala y resiliencia
- Objetivo de generación: **1 000 millones** de detecciones (`target_samples`),
  semilla fija `seed = 42` (reproducible).
- Salida en **Parquet** particionado estilo Hive `year=/month=/day=/hour=`
  (`simulation/writers.py`), apto para *predicate pushdown* por tiempo.
- **Checkpoint/resume** cada 250 000 eventos (`save_checkpoint`): tras un corte de
  energía la corrida se reanuda sin perder trabajo.

### 2.5 Dataset efectivamente usado
Para el benchmark se cargó en PostgreSQL la ventana **s100M** del Parquet
(estadísticas reales en [`data/dataset_stats.json`](data/dataset_stats.json)):

| Métrica | Valor |
|---|---|
| Filas | **100 225 733** |
| Placas distintas | 3 180 285 |
| Cámaras | 500 |
| Rango temporal | 2026-05-07 08:00 → 2026-05-19 18:00 (~12.4 días) |
| Ratio | ~8.06 M filas/día |
| Parquet | ~10.83 GB |
| Mezcla vehículos | car 78.0 % · moto 18.0 % · truck 4.0 % |

Todas las escalas del benchmark (s50K…s15M) son **sub-ventanas temporales** que
arrancan en `2026-05-07T08:00`, contenidas con holgura en este rango.

---

## 3. Almacenamiento: los dos motores

| | **PostgreSQL 16** | **Apache Spark 3.5.8** |
|---|---|---|
| Formato | Tabla relacional | Lee Parquet directo |
| Partición | Por **mes** (RANGE en `timestamp`) | Archivos Hive por hora |
| Índices | `(plate,ts)`, `(camera_id,ts)`, `(ts)` | — (sin índices) |
| Carga previa | **ETL `COPY`** Parquet→tabla (`analytics/loaders/postgres_loader.py`) | Ninguna |
| Filtro por escala | `WHERE timestamp >= … AND < …` (usa índice `ts`) | `df.filter(timestamp …)` sobre el Parquet completo |

Diferencia clave de diseño: **Postgres paga una vez** el costo de ETL + indexación y
luego responde consultas con índices; **Spark no carga nada**, pero cada consulta
**re-escanea** el Parquet relevante. Esta asimetría explica buena parte de los
resultados (ver análisis).

El ETL (`postgres_loader.py`) crea el esquema particionado, **elimina los índices
antes** de la carga masiva con `COPY` (mucho más rápido) y los **recrea al final**.

---

## 4. Cargas de trabajo (workloads)

Cinco preguntas de negocio, cada una implementada en **SQL** (Postgres) y **PySpark**
(Spark). Código: `analytics/workloads/`.

| ID | Categoría | Pregunta de negocio | Postgres | Spark |
|---|---|---|---|---|
| **W1** | Reportes | Conteo de detecciones por cámara y hora | `GROUP BY camera_id, hour` | `groupBy + count` |
| **W2** | Histogramas | Histograma de velocidad por tipo de vehículo (20 buckets) | `WIDTH_BUCKET` | `floor(speed/5)` + `groupBy` |
| **W3** | Detección individual | Trayectoria completa de **una** placa | lookup por índice `(plate,ts)` | `filter(plate=…)` (full scan) |
| **W4** | Alertas | Misma placa en cámaras distintas dentro de una ventana de 120 s | `LEAD() OVER (PARTITION BY plate)` | `Window` + `lead` |
| **W5** | Itemsets frecuentes | Rutas de cámaras co-visitadas habitualmente | **self-join O(N²)** + `GROUP BY` | **FP-Growth** (MLlib, `minSupport=0.05`) |

**W5 es el workload central** del experimento: en Postgres se resuelve con un
self-join de la tabla consigo misma (`a JOIN b USING(plate) WHERE a.cam < b.cam`),
intencionalmente **O(N²)** para evidenciar el límite del SGBDR; en Spark se usa el
algoritmo distribuido **FP-Growth** (transacción = placa, ítem = cámara, itemset
frecuente = ruta habitual). Detalle conceptual en
`analytics/frequent_itemsets.html`.

> Validación cruzada: en cada escala Spark y Postgres producen los **mismos**
> resultados (p. ej. en W5 el par de cámaras más frecuente y su frecuencia
> coinciden), lo que confirma que ambas implementaciones responden la misma pregunta.

---

## 5. Topología del cluster Spark

El cluster se levanta con **Docker Compose** (`docker-compose.yml`), todo sobre un
único host (24 hilos / 80 GB), en una red interna que comparte con PostgreSQL:

- **1 spark-master** + **4 spark-worker** × **4 cores** × **12 GB** = **16 cores,
  48 GB** de capacidad de ejecución.
- **1 spark-client** (driver, 5 GB) que ejecuta `analytics.bench` y lee el código +
  datos montados.
- **executor**: 10 GB heap, 4 cores; `cores.max = 16`; `shuffle.partitions = 400`.

> **Nota de infraestructura**: por defecto WSL2 limita la RAM al 50 % del host
> (~39 GB), insuficiente para el cluster. Se subió a **64 GB** mediante
> `C:\Users\<user>\.wslconfig` (`memory=64GB`), dejando 16 GB a Windows. Sin este
> ajuste el cluster sufría *OOM-kill* (exit 137).

---

## 6. Metodología del benchmark

Orquestador: `analytics/bench.py`. Configuración: `analytics/config/cluster.yaml`.

1. **Escalas como ventanas temporales.** Cada escala es un rango `[start, end)` que,
   al ritmo de ~8.06 M filas/día, produce el volumen objetivo. La escalera:

   | Escala | Ventana desde 2026-05-07T08:00 | Filas ≈ |
   |---|---|---|
   | s50K | +10 min | 50 K |
   | s100K | +20 min | 100 K |
   | s150K | +30 min | 150 K |
   | s200K | +40 min | 200 K |
   | s500K | +1.5 h | 500 K |
   | s1M | +3 h | 1 M |
   | s10M | +30 h | 10 M |
   | s15M | +45 h | 15 M |

2. **Repeticiones.** Postgres: **3 repeticiones** (se reporta la **mediana**) + 1
   warm-up. Spark: **1 repetición** por celda. La asimetría es deliberada: el tiempo
   de Spark está dominado por un **piso de overhead muy estable** (variación < 2 %
   entre repeticiones en pruebas previas), de modo que 1 repetición es representativa
   y permite completar el barrido en ~3 h en lugar de ~12 h. Se documenta como
   limitación en el análisis.

3. **Medición.** Solo se cronometra la **ejecución del workload** (filtro + cómputo +
   `collect`/`fetchall`) con `time.perf_counter`
   (`spark_engine.py::run_workload`, `postgres_engine.py`). El arranque de la
   `SparkSession` y la apertura de conexión quedan **fuera** del cronómetro.

4. **Persistencia.** Cada corrida añade una fila a
   `analytics/results/results_ladder.csv` con
   `engine, scale, workload, repeat, elapsed_s, rowcount, ts_run, preview, error`.

El resultado: **8 escalas × 5 workloads × 2 motores = 80 celdas** (160 filas
contando las 3 reps de Postgres), la base de todas las figuras y tablas de este
paquete.
