# `analytics/` — Benchmark Spark vs PostgreSQL (objetivo 3)

Implementa el objetivo específico 3 de la tesis: demostrar la arquitectura
con algoritmos de toma de decisiones (alertas, reportes, detección individual,
histogramas, ítems frecuentes) y comparar su ejecución entre un motor
big-data (Apache Spark) y un SGBDR relacional (PostgreSQL) a tres escalas
de datos (~10 M / ~100 M / ~1 B filas).

Spec: [`specs/analytics_benchmark.md`](../specs/analytics_benchmark.md).

## Prerequisitos

```bash
pip install -r requirements.txt          # añade psycopg2-binary, pyspark, matplotlib
```

### PostgreSQL via Docker (recomendado)

El `docker-compose.yml` en la raíz levanta Postgres 16 con los mismos
credenciales (`tesis:tesis@localhost:5432/tesis`) que `analytics/config/default.yaml`
y con tuning aplicado para bulk load + queries OLAP en Mac mini M4 24 GB
(shared_buffers=4GB, work_mem=256MB, etc.).

```bash
docker compose up -d              # arranca el contenedor en background
docker compose logs -f postgres   # opcional: ver logs
docker compose down               # detener (los datos persisten en el volumen pg_data)
docker compose down -v            # detener y BORRAR los datos del volumen
```

> **Disco:** la carga completa (~1 B filas + índices) ocupa ~100–150 GB en
> el volumen `pg_data` (Docker Desktop almacena los volúmenes en su imagen
> de disco virtual). En Docker Desktop → Settings → Resources → Disk image
> size, sube el límite a ≥250 GB antes de cargar.

## Carga inicial Parquet → PostgreSQL

Con el contenedor ya corriendo (`docker compose up -d`):

```bash
# smoke (primeros 10 archivos parquet)
python -m analytics.loaders.postgres_loader --max-files 10
# carga completa (varias horas, ~100-150 GB)
python -m analytics.loaders.postgres_loader
```

El loader hace `DROP INDEX` antes de COPY y los recrea al final para ganar
velocidad. La tabla es particionada por mes (`PARTITION BY RANGE (timestamp)`).

## Correr el benchmark

```bash
# todo: ambos motores, tres escalas, los 5 workloads, 3 repeticiones
python -m analytics.bench

# subset: solo Spark, escala media, workloads de reportes + histogramas
python -m analytics.bench --engines spark --scales s100M --workloads w1,w2

# parametros: placa concreta para W3
python -m analytics.bench --workloads w3 --param w3_plate=PBB926
```

Resultados se appendean a `analytics/results/results.csv` con columnas:
`engine, scale, workload, repeat, elapsed_s, rowcount, ts_run, preview, error`.

## Gráficos y tabla LaTeX

```bash
python -m analytics.plots
# -> analytics/results/plots/scaling_w*.png
# -> analytics/results/plots/results_table.tex
```

## Workloads

| ID | Categoría objetivo 3 | Pregunta |
|---|---|---|
| `w1` | Reportes | Conteo de detecciones por cámara y hora |
| `w2` | Histogramas | Histograma de velocidad por tipo de vehículo |
| `w3` | Detección individual | Trayectoria completa de una placa |
| `w4` | Alertas | Misma placa en cámaras distintas en <120 s |
| `w5` | Ítems frecuentes | Itemsets de cámaras frecuentemente co-visitadas |

W5 en Spark usa **FP-Growth (MLlib)**; en Postgres usa **self-join** O(N²) —
elegido a propósito para evidenciar el límite del SGBDR en este caso.

## Estructura

```
analytics/
├── config/default.yaml         # paths, DSN, escalas, params
├── scales.py                   # Scale(start,end) por nombre
├── workloads/
│   ├── base.py                 # Workload Protocol (SQL + Spark)
│   ├── w1_camera_hour.py
│   ├── w2_speed_hist.py
│   ├── w3_plate_trajectory.py
│   ├── w4_alert_window.py
│   └── w5_freq_itemsets.py
├── engines/
│   ├── postgres_engine.py      # conn + timing
│   └── spark_engine.py         # SparkSession + dataset + timing
├── loaders/
│   └── postgres_loader.py      # Parquet -> COPY a tabla particionada
├── bench.py                    # orquestador CLI
├── plots.py                    # gráficos + tabla LaTeX
└── results/                    # CSV + PNGs generados
```
