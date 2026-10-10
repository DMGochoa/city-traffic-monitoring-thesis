# Spec: Simulación de tráfico para generación de dataset sintético

## Contexto

La tesis (UTP, big data para gestión de cámaras de ciudad inteligente) necesita un dataset sintético a gran escala para validar los algoritmos del componente big data. La detección de placas (YOLOv8) ya está implementada, pero no existe una fuente de datos masiva con eventos de detección estructurados que permita comparar:

- **Frequent itemsets** sobre rutas/cámaras (qué grupos de cámaras "ven" frecuentemente las mismas placas).
- **Consultas relacionales** equivalentes (joins/group-by/window functions sobre las mismas detecciones).

La solución es un módulo `simulation/` que:

1. Construye un grafo de la ciudad real (Pereira vía OpenStreetMap).
2. Coloca cámaras en intersecciones de alta centralidad.
3. Spawnea vehículos con origen/destino y probabilidad de completar el viaje.
4. Emite eventos de detección cuando un vehículo cruza una arista con cámara.
5. Persiste a Parquet (default) y opcionalmente Delta Lake, con escritura por chunks (streaming) para no limitar el volumen.

## Decisiones (confirmadas)

| Item | Elección |
|---|---|
| Grafo | OSMnx → Pereira (cacheado en disco como `pereira.graphml`) |
| Vehículo lifecycle | Probabilidad de completar viaje origen–destino |
| Schema | Eventos detección por cámara (grano fino, una fila por cruce) |
| Output | Parquet por defecto + flag `--delta` opcional |
| Cámaras | Top-K nodos por betweenness centrality |
| Configuración | `argparse` + YAML (`config/default.yaml`) |
| Escala | Configurable sin límite duro → escritura streaming por chunks |

## Estructura del módulo

```
Tesis/
├── specs/
│   └── simulation.md                # ← este archivo
└── simulation/
    ├── __init__.py
    ├── main.py                      # entry point: argparse + orquestación
    ├── config/
    │   └── default.yaml             # bbox Pereira, n_cameras, distribuciones
    ├── city.py                      # build/load OSMnx + colocación de cámaras
    ├── vehicles.py                  # spawn, ruteo (shortest path), step()
    ├── simulator.py                 # loop principal: tick → mover → detectar → escribir
    ├── writers.py                   # ParquetStreamWriter / DeltaStreamWriter
    ├── plates.py                    # generador de placas sintéticas (Colombia: ABC123)
    └── utils.py                     # tiempo simulado, seed, helpers
```

## Diseño detallado

### `city.py` — Grafo y cámaras

- `load_city_graph(place: str, cache_dir: Path) -> nx.MultiDiGraph`
  - Si existe `cache_dir/pereira.graphml` → cargar.
  - Si no → `osmnx.graph_from_place("Pereira, Colombia", network_type="drive")` y guardar.
  - Normalizar atributos: `length` (m), `maxspeed` (km/h, normalizar strings/listas/None → default 40), `osmid`, `name`.
- `place_cameras(graph, k: int, seed: int) -> dict[node_id, camera_id]`
  - Calcular `nx.betweenness_centrality` (con `k` muestras si el grafo es grande).
  - Tomar top-K nodos. Asignar `camera_id` 0..K-1.
  - Las cámaras "ven" cualquier vehículo que entra al nodo (intersección).

### `vehicles.py` — Modelo del vehículo

- `Vehicle` (dataclass):
  - `vehicle_id: int`, `plate: str`, `vtype: str` (car/truck/motorcycle), `color: str`
  - `route: list[node_id]` (precomputed via `nx.shortest_path` ponderado por tiempo)
  - `route_idx: int`, `edge_progress_m: float`, `speed_kmh: float`
  - `complete_prob: float` (sampleada al spawn, e.g., Beta(8,2) → media ~0.8)
- `spawn_vehicle(graph, rng, distributions) -> Vehicle`
- `step(vehicle, dt_seconds, graph, rng) -> StepResult`
  - Avanza `edge_progress_m += speed * dt`.
  - Si cruza un nodo: con prob `(1 - complete_prob)^(1/expected_steps)` el vehículo abandona la ruta.
  - Si llegó al destino: despawn natural.
  - Devuelve evento de detección si el nodo cruzado tiene cámara.

### `simulator.py` — Loop principal

```python
def run_simulation(cfg: SimConfig, writer: StreamWriter) -> SimStats:
    graph = load_city_graph(...)
    cameras = place_cameras(graph, cfg.num_cameras, cfg.seed)
    rng = np.random.default_rng(cfg.seed)
    active: dict[int, Vehicle] = {}
    emitted = 0
    sim_time = cfg.start_time
    while emitted < cfg.target_samples:
        # 1. Mantener población entre min_cars y max_cars
        target_pop = rng.integers(cfg.min_cars, cfg.max_cars + 1)
        while len(active) < target_pop:
            v = spawn_vehicle(graph, rng, cfg.distributions)
            active[v.vehicle_id] = v
        # 2. Step de cada vehículo
        events = []
        for v in list(active.values()):
            result = step(v, cfg.dt_seconds, graph, rng)
            if result.detection:
                events.append(result.detection.with_time(sim_time))
            if result.despawned:
                del active[v.vehicle_id]
        # 3. Escribir batch
        if events:
            writer.write_batch(events)
            emitted += len(events)
        sim_time += timedelta(seconds=cfg.dt_seconds)
    return SimStats(emitted=emitted, ...)
```

### `writers.py` — Escritura streaming

```python
class StreamWriter(Protocol):
    def write_batch(self, events: list[DetectionEvent]) -> None: ...
    def close(self) -> None: ...
```

- `ParquetStreamWriter`:
  - Buffer interno (default 50k filas) → cuando se llena, convierte a `pa.RecordBatch`.
  - Escribe vía `pq.ParquetWriter` particionado por `year/month/day/hour`.
  - Una `ParquetWriter` abierta por archivo de partición; rota cuando cambia la hora.
- `DeltaStreamWriter` (opcional, lazy import):
  - Usa `deltalake.write_deltalake(..., mode="append", partition_by=["year","month","day","hour"])`.

### `main.py` — CLI

```bash
python -m simulation.main \
  --config simulation/config/default.yaml \
  --min-cars 200 \
  --max-cars 500 \
  --target-samples 10_000_000 \
  --num-cameras 50 \
  --dt-seconds 1.0 \
  --output-dir data/sim_pereira \
  --delta              # opcional; si está, escribe Parquet + Delta
  --seed 42
```

CLI flags overridean el YAML. El YAML lleva la config no-trivial: place name, distribuciones de tipo de vehículo, color, velocidad, betas de `complete_prob`.

## Schema de detección (Parquet)

| Columna | Tipo | Descripción |
|---|---|---|
| `timestamp` | `timestamp[us, tz=UTC]` | Tiempo simulado |
| `camera_id` | `uint16` | 0..K-1 |
| `plate` | `string` | placa sintética (ABC123) |
| `vehicle_id` | `uint64` | id interno (puede repetirse en sesiones largas) |
| `node_id` | `uint64` | OSM node id donde detectó |
| `edge_id` | `string` | "{u}-{v}" arista que estaba recorriendo |
| `speed_kmh` | `float32` | velocidad instantánea |
| `vehicle_type` | `dictionary<string>` | car/truck/motorcycle |
| `vehicle_color` | `dictionary<string>` | white/black/red/... |
| `heading_deg` | `float32` | rumbo de la arista |
| `year`, `month`, `day`, `hour` | `int16/int8` | columnas de partición |

Tipos `dictionary` para columnas categóricas → compresión natural sin pre-procesar.

## Dependencias nuevas

Agregar a `requirements.txt`:

```
osmnx==1.9.3
pyarrow==15.0.0
deltalake==0.16.0
```

`networkx`, `numpy`, `pandas`, `pyyaml` ya están.

## Verificación end-to-end

1. **Smoke test** (~1 min):
   ```bash
   python -m simulation.main --target-samples 10_000 --num-cameras 10 \
     --min-cars 20 --max-cars 50 --output-dir data/sim_smoke
   ```
   Verificar: archivo Parquet creado, `pq.read_table(...).num_rows == 10_000`, schema correcto, sin nulls en columnas obligatorias.
2. **Validar grafo**: >100 nodos, componente fuertemente conectado razonable.
3. **Validar coherencia**:
   - Un mismo `vehicle_id` aparece en cámaras consecutivas a lo largo de su ruta.
   - `timestamp` es monotónico ordenando por `(vehicle_id, timestamp)`.
4. **Validar escala**: `--target-samples 1_000_000` con memoria <500 MB.
5. **Frequent itemsets sanity check**: agrupar por `plate` → set de `camera_id`, aplicar Apriori (mlxtend), confirmar patrones en cámaras de alta centralidad.
6. **Comparación con relacional**: cargar Parquet a SQLite/PostgreSQL, ejecutar consulta equivalente, documentar tiempos.

## Fuera de scope (futuro)

- Modelo de tráfico realista (semáforos, congestión, capacidad de aristas).
- Visualización en tiempo real (folium/pydeck).
- Integración con pipeline YOLO real (sustituir detecciones sintéticas por inferencia sobre videos).
