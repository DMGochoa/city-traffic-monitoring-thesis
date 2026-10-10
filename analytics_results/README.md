# `analytics_results/` — Paquete de resultados para la tesis

Comparación **PostgreSQL vs Apache Spark** para la gestión de detecciones de cámaras
en una ciudad inteligente (Objetivo 3). Este paquete reúne, en un solo lugar y de
forma reproducible, la **arquitectura del experimento**, las **figuras** de
escalabilidad y el **análisis** de los resultados, listos para insertar en la tesis.

## Contenido

| Archivo | Qué es |
|---|---|
| [`01_arquitectura.md`](01_arquitectura.md) | Arquitectura completa: simulación de tráfico → almacenamiento → workloads → cluster → metodología del benchmark. |
| [`02_analisis_resultados.md`](02_analisis_resultados.md) | Análisis de los resultados: hallazgos, tablas, interpretación y limitaciones. |
| [`generate_report.py`](generate_report.py) | Script reproducible que genera todas las figuras y tablas desde el CSV. |
| `data/results_ladder.csv` | Datos crudos del benchmark (8 escalas × 5 workloads × 2 motores; 160 filas). |
| `data/dataset_stats.json` | Estadísticas reales del dataset (100.2 M filas, 500 cámaras, mezcla de vehículos). |
| `figures/*.png` | 9 figuras (diagrama de arquitectura + curvas de escalabilidad). |
| `tables/tabla_comparativa.{tex,md}` | Tabla comparativa de tiempos en LaTeX y Markdown. |

## Figuras

| Figura | Descripción |
|---|---|
| `fig01_arquitectura.png` | Diagrama de bloques del pipeline de extremo a extremo. |
| `fig02_scaling_w1..w5.png` | Tiempo vs nº de filas (log-log), Postgres vs Spark, por workload. |
| `fig03_overview_grid.png` | Panel 2×3 con los cinco workloads juntos. |
| `fig04_w5_convergencia.png` | Ratio Spark÷Postgres en W5 (de 328× a 1.6×): la figura clave. |
| `fig05_spark_floor.png` | Piso de overhead fijo de Spark vs escalado de Postgres. |

## Resultado en una frase

En el rango 50 K–15 M filas y en los cinco workloads, **PostgreSQL indexado supera a
Spark**; no hay *crossover*. Pero W5 (itemsets frecuentes) **converge** de 328× a
1.6×, señalando que el beneficio de Spark emergería a mayor escala o con hardware
distribuido real. → conclusión **híbrida**: Postgres para lo operativo, Spark para
analítica masiva por lotes.

## Cómo regenerar

```bash
# Desde la raíz del repo. Requiere matplotlib + numpy (no Spark ni Docker).
python analytics_results/generate_report.py
```

Las estadísticas del dataset (`data/dataset_stats.json`) se extrajeron una vez de
PostgreSQL; el resto se deriva por completo de `data/results_ladder.csv`.

> La tabla LaTeX requiere `\usepackage{booktabs, multirow}`.
