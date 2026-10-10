# Simulación de tráfico — `simulation/`

Genera un dataset sintético de eventos de detección de cámaras de tráfico simulando una ciudad real (Pereira por defecto) como un grafo de OpenStreetMap, con vehículos que circulan por rutas origen–destino y emiten una detección cada vez que cruzan una intersección con cámara.

El objetivo es producir un volumen grande de datos para comparar:
- **Frequent itemsets** sobre rutas/cámaras.
- **Consultas relacionales** equivalentes (SQL).

## Instalación

Las dependencias adicionales (sobre las del proyecto raíz) son:

```
osmnx==1.9.3
pyarrow==15.0.0
deltalake==0.16.0
```

Ya están listadas en `requirements.txt` del proyecto. Para instalar:

```
venv/Scripts/python -m pip install -r requirements.txt
```

## Uso rápido

Ejecutar desde la raíz del repo:

```
python -m simulation.main --target-samples 10_000_000 --output-dir data/sim_pereira
```

Smoke test corto (~30 s):

```
python -m simulation.main --target-samples 5000 --num-cameras 10 \
  --min-cars 30 --max-cars 60 --output-dir data/sim_smoke
```

Con escritura simultánea a Delta Lake:

```
python -m simulation.main --target-samples 1_000_000 --delta \
  --output-dir data/sim_pereira
```

## Configuración

Hay dos niveles de configuración:

### 1. YAML — `simulation/config/default.yaml`

Lleva los parámetros declarativos (lugar, distribuciones, defaults). Editable directamente.

```yaml
place: "Pereira, Risaralda, Colombia"   # usado por OSMnx (nominatim)
cache_dir: data/graph_cache              # caché del grafo .graphml
output_dir: data/sim_pereira             # salida Parquet por defecto

num_cameras: 500         # K cámaras por betweenness centrality
min_cars: 2000           # población activa mínima
max_cars: 3000           # población activa máxima
target_samples: 1_000_000_000  # filas de detección a generar
dt_seconds: 1.0          # paso de simulación
start_time: "2026-05-07T08:00:00"
seed: 42
buffer_size: 50000       # filas por batch antes de volcar a Parquet/Delta
checkpoint_every: 250000 # eventos entre cada flush + checkpoint (resiliencia)

distributions:
  vehicle_types:         # debe sumar 1.0
    car: 0.78
    motorcycle: 0.18
    truck: 0.04
  vehicle_colors:        # debe sumar 1.0
    white: 0.30
    gray: 0.20
    black: 0.15
    red: 0.10
    blue: 0.10
    silver: 0.08
    other: 0.07
  speed_kmh_range: [25.0, 60.0]   # uniforme
  complete_prob_beta: [8.0, 2.0]  # Beta(α,β); media = α/(α+β) ≈ 0.8
```

### 2. CLI flags (sobreescriben el YAML)

| Flag | Descripción | Default (del YAML) |
|---|---|---|
| `--config PATH` | YAML alterno | `simulation/config/default.yaml` |
| `--place STR` | Lugar OSMnx (formato Nominatim) | `Pereira, Risaralda, Colombia` |
| `--cache-dir PATH` | Carpeta del caché del grafo | `data/graph_cache` |
| `--output-dir PATH` | Salida Parquet | `data/sim_pereira` |
| `--num-cameras INT` | Número de cámaras | 50 |
| `--min-cars INT` | Población activa mínima | 200 |
| `--max-cars INT` | Población activa máxima | 500 |
| `--target-samples INT` | Filas de detección a generar | 10000000 |
| `--dt-seconds FLOAT` | Paso de simulación (s) | 1.0 |
| `--start-time STR` | ISO datetime inicial | `2026-05-07T08:00:00` |
| `--seed INT` | Semilla RNG (reproducibilidad) | 42 |
| `--buffer-size INT` | Filas por batch antes de volcar | 50000 |
| `--delta` | Habilita escritura a Delta Lake | off |
| `--checkpoint-every INT` | Eventos entre flush + checkpoint | 250000 |
| `--fresh` | Ignora checkpoint existente y empieza de cero | off |

## Modelo de simulación

### Grafo

- Carga vía `osmnx.graph_from_place` (cacheado en `cache_dir/<place>.graphml`).
- Se extrae el **componente fuertemente conectado más grande** (LSCC) para garantizar que cualquier par origen–destino tenga ruta.
- Atributos normalizados por arista: `length_m`, `maxspeed_kmh`, `travel_time_s`.

### Cámaras

- Se colocan en los **K nodos con mayor betweenness centrality** (calculada con muestreo de 500 fuentes, ponderada por `travel_time_s`).
- Una cámara cubre toda la **intersección** (nodo): registra cualquier vehículo que cruza, sin importar la calle de entrada. La calle origen y dirección quedan en `edge_id` y `heading_deg`.

### Vehículos

- **Spawn** mantiene la población activa entre `min_cars` y `max_cars` cada tick.
- A cada vehículo se le asigna:
  - `plate` sintética (formato Colombia: `ABC123` carros, `ABC12D` motos)
  - `vehicle_type` y `vehicle_color` (categóricos según distribución)
  - `speed_kmh` (uniforme dentro del rango configurado)
  - `complete_prob ~ Beta(α, β)`: probabilidad de completar el viaje origen–destino
  - Ruta = camino más corto en tiempo (Dijkstra ponderado por `travel_time_s`)
- En cada tick avanza `speed_kmh / 3.6 * dt` metros sobre su arista actual.
- Al cruzar el nodo destino de la arista:
  - Si tiene cámara → emite `DetectionEvent`.
  - Si la ruta termina o el vehículo decidió "abandonar" allí → despawn.

### Lifecycle ("probabilidad de vida")

Al spawnear, se decide con `Bernoulli(complete_prob)` si el vehículo va a completar el viaje. Si no, se elige un nodo intermedio aleatorio donde abandonará la ruta. Esto reproduce el comportamiento de viajes incompletos sin necesidad de una decisión per-tick.

## Schema de salida

### Parquet (layout Hive)

Particionado por `year=YYYY/month=MM/day=DD/hour=HH/part-NNNNN.parquet`. Las columnas de partición **no** se duplican dentro del archivo (vienen del path).

Columnas dentro del archivo:

| Columna | Tipo | Descripción |
|---|---|---|
| `timestamp` | `timestamp[us, tz=UTC]` | Tiempo simulado |
| `camera_id` | `uint16` | 0..K-1 |
| `plate` | `string` | Placa sintética |
| `vehicle_id` | `uint64` | ID interno (puede repetirse en sesiones largas) |
| `node_id` | `uint64` | OSM node id donde detectó |
| `edge_id` | `string` | `"{u}-{v}"` arista por la que llegó |
| `speed_kmh` | `float32` | Velocidad instantánea |
| `vehicle_type` | `dict<string>` | car / motorcycle / truck |
| `vehicle_color` | `dict<string>` | white / gray / black / ... |
| `heading_deg` | `float32` | Rumbo geográfico (0=norte, sentido horario) |

### Delta Lake

Misma información que Parquet, con tres diferencias:
- Las columnas `year/month/day/hour` **sí** están dentro de los archivos (Delta lo requiere).
- `vehicle_type` y `vehicle_color` son `string` puro (Delta no soporta `Dictionary`).
- Se obtiene log transaccional, time travel y schema evolution.

Salida en `<output_dir>_delta/` cuando se pasa `--delta`.

## Grafo de Pereira (referencia)

Estadísticas del grafo descargado por OSMnx con `network_type="drive"`:

| Métrica | Valor |
|---|---|
| Nodos crudos | 6 355 |
| Aristas crudas | 14 223 |
| Nodos en LSCC (usables) | **6 333** |
| Aristas en LSCC | 14 190 |
| **Intersecciones reales** (`street_count ≥ 3`) | **4 881** |
| Endpoints (`street_count == 1`) | 1 418 |
| Puntos intermedios (`street_count == 2`) | 34 |

**Recomendación**: el máximo significativo para `--num-cameras` está alrededor de **4 800** (intersecciones reales). Más allá empezarías a colocar cámaras en endpoints o puntos intermedios de calles, lo cual no tiene sentido físico (aunque el código lo permite). En la práctica, valores entre 30 y 200 cámaras producen patrones de coocurrencia interesantes para frequent itemsets.

> Nota: actualmente `place_cameras` selecciona top-K por betweenness centrality sobre **todos** los nodos del LSCC. La centralidad de endpoints suele ser ~0, por lo que en la práctica nunca aparecen entre los top-K para K razonables. Si se requiere garantía explícita, se puede pre-filtrar por `street_count >= 3` antes de calcular la centralidad.

## Resiliencia (checkpointing)

Las corridas grandes (1B filas ≈ varios días) necesitan tolerar cortes de luz, kills accidentales o reinicios. El simulador implementa checkpointing automático:

**Cómo funciona**

- Cada `checkpoint_every` eventos emitidos, el simulador hace:
  1. `writer.flush()` → vuelca el buffer del Parquet, **cierra los archivos abiertos** (los hace durables en disco) y rota el `_file_counters` para que el siguiente batch escriba en `part-NNNNN.parquet` con el siguiente índice.
  2. Guarda atómicamente un pickle en `<output_dir>/_checkpoint.pkl` con: `sim_time`, `next_vehicle_id`, todos los vehículos activos, `SimStats`, estado del RNG y un hash de la configuración relevante.
- Si el proceso recibe `SIGINT` (Ctrl+C) o `SIGTERM`, termina el tick actual, hace flush + checkpoint y sale limpiamente.
- Si la máquina pierde poder bruscamente, el último checkpoint en disco es el del último flush exitoso (escritura atómica `tmp` + `rename`).

**Reanudar tras un corte**

Solo vuelve a ejecutar el mismo comando. Si existe `_checkpoint.pkl` en `output_dir`, se reanuda automáticamente:

```
python -m simulation.main
[sim] Resumido desde checkpoint: emitted=27_500_000 active=2814 sim_time=2026-05-09T13:42:18+00:00
```

Los Parquet ya escritos en disco quedan tal cual; los nuevos eventos se anexan en archivos nuevos dentro de las particiones correspondientes (no hay conflicto porque cada checkpoint rota los `part-NNNNN.parquet`).

**Empezar de cero**

Borra `output_dir` (o al menos `_checkpoint.pkl`) o pasa `--fresh`:

```
python -m simulation.main --fresh
```

**Cambiar parámetros**

El checkpoint guarda un hash de los parámetros que afectan la simulación (`place`, `num_cameras`, `min_cars`, `max_cars`, `dt_seconds`, `start_time`, `seed`, `distributions`). Si cualquiera cambia entre corridas, la reanudación falla con un mensaje explícito — borra el checkpoint o usa `--fresh`.

`target_samples` **sí** se puede aumentar entre corridas: si terminó una corrida con 100M filas y luego subes a 200M, el resume continúa hasta llegar a 200M.

**Tradeoff de `checkpoint_every`**

- Más bajo (e.g., 50_000) → menos pérdida potencial tras un crash, pero más overhead de I/O y más archivos pequeños en cada partición.
- Más alto (e.g., 1_000_000) → menos overhead, pero pierdes hasta 1M de eventos si crashea entre checkpoints.
- Default 250_000 → flush cada ~1–2 min con la config alta; balance razonable.

## Reproducibilidad

Toda la aleatoriedad pasa por `numpy.random.default_rng(seed)`. Con la misma `--seed`, mismo grafo cacheado y misma config, la simulación es bit-exact (incluyendo a través de un resume desde checkpoint, ya que el estado del RNG se persiste).

## Performance / escala

- Throughput observado en el smoke test: ~150 detecciones/s reales en CPU única.
- **Escala objetivo (10M filas)**: estimación ~18 horas de wall-clock con la config por defecto. Si necesitas más velocidad: subir `--max-cars` aumenta detecciones/tick, o reducir `--dt-seconds` (a costa de más ticks).
- **Memoria**: el buffer Parquet (`buffer_size`) está acotado; el RAM mayor es la población activa de vehículos (~500 dataclasses) y el grafo (~50 MB). Total < 500 MB para cualquier `target_samples`.

## Estructura del paquete

```
simulation/
├── __init__.py
├── main.py          # CLI + orquestación
├── city.py          # carga grafo, normalización, betweenness, headings
├── vehicles.py      # Vehicle/DetectionEvent/StepResult, spawn, step
├── plates.py        # generador de placas Colombia
├── simulator.py     # SimConfig, run_simulation
├── writers.py       # ParquetStreamWriter, DeltaStreamWriter, FanoutWriter
├── utils.py         # YAML, datetime, deep_merge
└── config/
    └── default.yaml
```

Más detalles en `specs/simulation.md`.
