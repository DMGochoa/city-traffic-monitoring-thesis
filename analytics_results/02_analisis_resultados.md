# Análisis de resultados: PostgreSQL vs Spark en la escalera 50K → 15M

> Lectura de los resultados del benchmark descrito en
> [`01_arquitectura.md`](01_arquitectura.md). Datos crudos:
> [`data/results_ladder.csv`](data/results_ladder.csv). Tablas completas en
> [`tables/`](tables/). Todas las cifras son **segundos**; Postgres es la mediana de
> 3 repeticiones y Spark una repetición (cluster de 4 workers).

---

## 1. Resumen ejecutivo

En **todo** el rango evaluado (50 mil a 15 millones de detecciones) y en los **cinco**
workloads, **PostgreSQL indexado es más rápido que Spark**. No se observa ningún
*crossover* (punto donde Spark gana) por debajo de 15 M filas. La hipótesis ingenua
"Spark distribuido vence al SGBDR a escala" **no se confirma** en esta topología (un
solo host). Sin embargo, el workload más pesado (**W5, itemsets frecuentes**) muestra
una **convergencia clara**: la ventaja de Postgres cae de **328×** a **1.6×** entre
50 K y 15 M, indicando dónde estaría el punto de cruce a volúmenes mayores.

![Panel de escalabilidad por workload](figures/fig03_overview_grid.png)

---

## 2. Hallazgo 1 — Spark tiene un "piso" de overhead fijo

En W1, W2, W3 y W4 el tiempo de Spark es **prácticamente constante** entre 50 K y
1 M filas:

- W1/W2/W4 ≈ **110–140 s**
- W3/W5 ≈ **210–260 s** (una pasada de shuffle adicional)

El tamaño del dato es **irrelevante** por debajo de ~1 M: lo que domina es el costo
fijo de **planificar el job, levantar tareas en los 4 workers y re-escanear el
Parquet** para filtrar por tiempo. El dato real solo "despierta" a Spark a partir de
s10M, donde el volumen por fin supera ese overhead (W5: 684 s en 10 M, 1074 s en
15 M).

![Piso de Spark vs escalado de Postgres](figures/fig05_spark_floor.png)

Postgres, en cambio, parte de **sub-milisegundos** y crece suavemente, ganándole a
Spark por factores de **60× a más de 100 000×** en las escalas pequeñas.

---

## 3. Hallazgo 2 — Postgres indexado domina por el diseño de almacenamiento

La razón es estructural (ver §3 de la arquitectura): Postgres **invierte una vez** en
ETL + índices y luego usa el índice `(timestamp)` para tocar **solo** las filas de la
ventana; Spark **re-escanea** el Parquet en cada consulta. A escalas pequeñas, leer
10.8 GB para devolver 50 K filas es desperdicio puro.

El caso extremo es **W3 (trayectoria de una placa)**:

| | s50K | s1M | s15M |
|---|---|---|---|
| PostgreSQL | 0.0007 s | 0.0009 s | 0.0009 s |
| Spark | 262.6 s | 247.4 s | 207.6 s |

Postgres resuelve un **lookup por índice** `(plate, timestamp)` en
**~0.9 milisegundos** a cualquier escala; Spark necesita un **full scan** (~250 s).
La diferencia es de **~250 000×** y es constante: es la distancia entre "ir directo
por índice" y "leerlo todo".

---

## 4. Hallazgo 3 — W5: el self-join de Postgres se vuelve super-lineal

W5 es el único workload donde Postgres **empieza a sufrir**. Su self-join O(N²)
escala mal:

| Escala | Postgres W5 | factor |
|---|---|---|
| s50K | 0.80 s | — |
| s500K | 11.1 s | ×14 (datos ×10) |
| s1M | 24.1 s | ×2.2 (datos ×2) |
| s10M | 366 s | ×15 (datos ×10) |
| s15M | 654 s | ×1.8 (datos ×1.5) |

El exponente empírico es ~**O(N^1.2–1.4)**: claramente **super-lineal**. Spark, con
FP-Growth distribuido, crece más despacio una vez superado su piso. El resultado es
una **convergencia** de las dos curvas:

![Convergencia de W5](figures/fig04_w5_convergencia.png)

| Escala | Ratio Spark ÷ Postgres |
|---|---|
| s50K | 328× |
| s1M | 10.5× |
| s10M | 1.9× |
| s15M | **1.6×** |

Las curvas **convergen pero no se cruzan** dentro de 15 M. Extrapolando las
tendencias (Postgres ~O(N^1.3), Spark ~lineal tras el piso), el **crossover de W5**
caería alrededor de **30–50 M filas** — o requeriría un cluster **multi-máquina real**
(no 4 contenedores compartiendo un host, donde la "distribución" no añade I/O ni CPU
físicos extra).

---

## 5. Curvas por workload

![W1](figures/fig02_scaling_w1.png)
![W2](figures/fig02_scaling_w2.png)
![W4](figures/fig02_scaling_w4.png)
![W5](figures/fig02_scaling_w5.png)

W4 (alerta con función de ventana) es el workload de Postgres que más crece
(0.09 s → 37 s), porque el `LEAD() OVER (PARTITION BY plate)` ordena por placa sobre
toda la ventana; aun así se mantiene **muy por debajo** del piso de Spark (~120 s) en
todo el rango.

---

## 6. Interpretación para la tesis

1. **A esta escala y topología, el SGBDR indexado es la opción correcta.** Para una
   ciudad como Pereira (~8 M detecciones/día), consultas operativas (reportes,
   alertas, búsqueda de una placa) sobre ventanas de horas o pocos días, PostgreSQL
   con un esquema particionado + índices responde en **milisegundos a decenas de
   segundos**, órdenes de magnitud mejor que Spark.

2. **El valor de Spark aparece en otro régimen.** Spark amortiza su overhead fijo
   solo cuando (a) el volumen por consulta es muy grande (≥ decenas de millones),
   (b) la operación es intrínsecamente costosa y paralelizable (como FP-Growth en
   W5), y/o (c) se dispone de **hardware distribuido real**. W5 es la evidencia de
   *hacia dónde* se inclina la balanza: su ventaja relativa de Postgres se erosiona
   de 328× a 1.6× y apunta a un cruce a mayor escala.

3. **Recomendación arquitectónica.** Una metodología big data para gestión de cámaras
   no es "Postgres **o** Spark", sino **híbrida**: PostgreSQL como capa operativa
   (consultas interactivas, alertas en tiempo casi real, búsquedas puntuales) y Spark
   reservado para **analítica masiva por lotes** (minería de patrones/rutas sobre
   meses de datos, reentrenamiento de modelos), donde su paralelismo y su lectura
   directa de Parquet sí compensan.

---

## 7. Limitaciones

- **Cluster en un solo host**: los 4 workers comparten CPU, RAM y disco de una
  máquina; no hay I/O de red distribuido real, lo que penaliza a Spark frente a un
  cluster físico de varias máquinas. El resultado es válido como *cota inferior* del
  beneficio de Spark.
- **Spark a 1 repetición**: aceptable por la baja varianza del piso de overhead, pero
  sin barras de error simétricas a las de Postgres (3 reps). Un trabajo futuro
  repetiría el barrido Spark a 3 reps.
- **Rango hasta 15 M**: el crossover de W5 no se alcanzó; confirmarlo requiere
  extender la escalera a 30–50 M (o más) y/o hardware distribuido.
- **Postgres con índices ideales**: los índices se diseñaron a la medida de los
  workloads; un esquema sin índices óptimos acercaría las curvas.

---

## 8. Reproducibilidad

```bash
# Regenera TODAS las figuras y tablas de este paquete a partir del CSV:
python analytics_results/generate_report.py
```

Insumos: `data/results_ladder.csv` (datos crudos del benchmark) y
`data/dataset_stats.json` (estadísticas reales del dataset). No requiere Spark ni
Docker: solo `matplotlib` + `numpy`.
