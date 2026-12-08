# Spec: Pendientes para que el repositorio respalde la tesis

Fecha: 7-dic-2026. Contexto: el segundo jurado (comentario #9) pidió no citar *scripts* ni rutas en el cuerpo de la
tesis. El cuerpo ya se reescribió y el **Anexo A, «Código y reproducibilidad»** de la tesis apunta a este repositorio
(`https://github.com/DMGochoa/city-traffic-monitoring-thesis`, rama por defecto `main`). Este documento lista lo que
falta para que quien siga ese enlace pueda reproducir lo que la tesis reporta.

## Validación realizada

Se buscó el material de cada objetivo en tres lugares:

1. Este repositorio: rama `main`, rama `revision-paper-poda` e historial completo (`git log --all`).
2. La carpeta del documento LaTeX de la tesis (`Latex/Anteproyecto_Maestria_Diego_Moreno 2/`).
3. Las demás carpetas de proyectos locales (`Projects/Python`, `Projects/Latex`, `Projects/overleaf`, `Projects/prueba`),
   buscando productores o consumidores de Kafka (`KafkaProducer`, `confluent_kafka`, `from kafka`, `format("kafka")`).

| Material | En `main` | En otra rama / local | En la carpeta de la tesis |
|---|---|---|---|
| Código del Objetivo 1 (productores y consumidores Kafka/Spark) | No | No se encontró en ningún lugar | No (solo resultados) |
| Resultados crudos del Objetivo 1 (4 CSV) | No | No | Sí: `objetivos/arquitectura_data/data/` |
| Detector (entrenamiento, evaluación, métricas) | Sí: `plate-detection/`, `runs/` | — | Copias de métricas en `objetivos/Deteccion_placas/data/` |
| Pesos del detector (`best.pt`) | No (ignorado por tamaño) | Local: `runs/plate_train/weights/` | — |
| Pipeline de OCR y evaluación | Sí: `plate-ocr/` | — | — |
| Simulación de tráfico | Sí: `simulation/` | — | — |
| Benchmark, barrido inicial sin poda | Sí: `analytics/`, `analytics_results/` | — | Copia idéntica de `generate_report.py` y `results_ladder.csv` |
| Benchmark con poda, 10 rondas (resultados **principales** del Obj. 3) | **No** | Solo en la rama `revision-paper-poda`: `analytics/paper_rev/`, `analytics/results/multi_runs/` | — |
| Corridas de 20–30 M (5 rondas) | No | Solo local, ignorado por `.gitignore` (`analytics/results/multi_runs_big*`) | — |
| Programas que generan las figuras de la tesis | No | — | Sí: `objetivos/*/make_figs_*.py`, `objetivos/Deteccion_placas/export_*.py`, `Paper_DM/revision_evaluadores/scripts/` |

## Pendientes, por prioridad

### 1. Código del Objetivo 1 (crítico)

El README lo marca como «Pendiente de incorporar» y no se encontró en ninguna de las ubicaciones revisadas. Sin él,
el Objetivo 1 es el único que no se puede reproducir desde el repositorio, y el Anexo A no puede citarlo.

**Qué debe contener**, según la metodología de la tesis (sección 3.1):

- **Productores** (Python), 3 instancias en paralelo, que generan eventos sintéticos de placa en JSON con un esquema
  fijo: marca temporal, identificador de cámara, placa, puntaje de confianza y metadatos de localización.
- **Topic** `plate-events` con 3 particiones, sobre un broker Kafka de un solo nodo.
- **Configuraciones del productor**:

  | Parámetro | B (línea de base) | C (optimizada) |
  |---|---|---|
  | `batch_size` | 16 KB | 128 KB |
  | `linger_ms` | 5 ms | 20 ms |
  | Compresión | `snappy` | `lz4` |
  | `flush()` sincrónico | una vez por segundo en el bucle | eliminado (envío asincrónico) |

- **Barrido**: tasas objetivo {1, 10, 100, 500, 1 000, 5 000, 10 000, 20 000, 25 000, 50 000, 75 000} eventos/s ×
  1, 2 y 3 consumidores × configuraciones B y C; 60 s por combinación.
- **Consumidores**: Spark Structured Streaming en el mismo *consumer group*, en microlotes, con conector `kafka`,
  escribiendo en Delta Lake en modo *append*, con un directorio de *checkpoint* por flujo. La sección de Análisis menciona
  un modo de procesamiento costoso por evento (variable `HEAVY_PROCESSING`) que debe quedar documentado aunque no se haya
  usado en el barrido.
- **Medición**: contadores del productor y consulta a la Kafka Admin API al final de cada intervalo. Salidas con las
  mismas columnas que los CSV de la tesis:
  - `exp_b_baseline.csv`, `exp_c_optimizado.csv`: `Experiment_ID, Rate, Num_Consumers, Num_Producers, Throughput,
    Success_Rate, Lag, Generated, Sent, Expected, Test_Duration`.
  - `comparison_b_vs_c.csv`: `Rate, Num_Consumers, Throughput_B, Success_B, Lag_B, Throughput_C, Success_C, Lag_C,
    Delta_Throughput_pct, Delta_Throughput_abs`.
  - `summary_obj1.csv`: `Num_Consumers, Num_Producers, Throughput_max_eps, Rate_at_max, Saturation_rate,
    Throughput_at_75k, Success_rate_at_75k_pct`.
  - Definición de `Lag` usada en la tesis: eventos que el productor **no logró enviar** en el intervalo (no es el rezago
    del consumidor, que no se midió).
- **Infraestructura**: un `docker-compose` (o ampliar el existente) con Kafka de un nodo y el clúster Spark.

**Estructura propuesta**: carpeta `streaming-infra/` con `producers/`, `consumers/`, `run_experiment.py`, `config/`
(B y C), `results/` (los 4 CSV, copiados desde `objetivos/arquitectura_data/data/` de la carpeta de la tesis) y un
`README.md` con el procedimiento.

**Criterio de aceptación**: con la configuración C y 1 consumidor, reproducir el comportamiento reportado: tasa de
éxito ≈ 100 % hasta 25 000 eventos/s y máximo aceptado del orden de 52 000–55 500 eventos/s en un equipo comparable.

**Si el código original no se puede recuperar**, hay dos salidas honestas:
- Reimplementarlo siguiendo esta especificación, volver a correr el barrido y reportar en la tesis que el código
  publicado es una reimplementación, comparando sus resultados con los originales.
- Publicar solo los resultados crudos en `streaming-infra/results/` y declararlo así en el README y en el Anexo A.

### 2. Llevar a `main` los resultados principales del Objetivo 3

La tesis basa sus conclusiones del Objetivo 3 en el protocolo con poda de particiones y 10 rondas, pero ese material
solo está en la rama `revision-paper-poda` (`analytics/paper_rev/run_multi.py`, `launch_overnight.ps1`,
`analytics/results/multi_runs/`). Quien abra el enlace del Anexo A verá `main`, donde solo está el barrido inicial
sin poda.

- Fusionar `revision-paper-poda` en `main` (o al menos esas carpetas).
- Decidir si se publican las corridas de 20–30 M (`analytics/results/multi_runs_big/multi_runs.csv`, hoy ignorado por
  `.gitignore`). Si se incorporan a la tesis, deben estar en el repositorio; los `eventlogs/` de Spark pueden seguir
  excluidos.

### 3. Programas que generan las figuras de la tesis

Las figuras vectoriales nuevas (comentario #8 del jurado) se generan con programas que hoy viven solo en la carpeta de
la tesis y leen datos de este repositorio:

- `objetivos/arquitectura_data/make_figs_obj1.py` (Obj. 1, lee los 4 CSV).
- `objetivos/Deteccion_placas/make_figs_detector.py`, `export_val_curves.py` y `export_ejemplos.py` (detector; leen
  `runs/plate_train/` y el conjunto de validación y usan `best.pt`).
- `objetivos/Deteccion_placas_ocr/make_figs_ocr.py` (OCR; lee `plate-ocr/data/`).
- `Paper_DM/revision_evaluadores/scripts/build_figs_multi*.py` y `analyze_multi.py` (Obj. 3 con poda).

Propuesta: una carpeta `thesis_figures/` con estos programas y sus datos intermedios
(`val_curves.json`, `ejemplos_pred.json`), con las rutas absolutas cambiadas por rutas relativas a la raíz del
repositorio.

### 4. Pesos del detector

El README dice que `best.pt` «se publica en Releases», pero el repositorio no tiene ninguna *release*. Opciones:
publicar una *release* con `runs/plate_train/weights/best.pt` (≈ 50 MB) o corregir el README. Sin los pesos no se
pueden reproducir el estudio de OCR ni las figuras del detector sin reentrenar.

### 5. Licencia

El repositorio no declara licencia, de modo que legalmente no se puede reutilizar el código. Al elegirla hay que tener
en cuenta que `plate-recognition/sort/` (A. Bewley) es GPL-3.0. Conviene también citar en el README las condiciones de
uso del conjunto de Roboflow *License Plate Recognition* v4.

### 6. Ajustes menores del README

- Actualizar la fila del Objetivo 1 cuando se resuelva el punto 1.
- Añadir una sección «Cómo se relaciona con la tesis» que refleje la tabla del Anexo A (sección de la tesis → carpeta).
- Mencionar el protocolo con poda (punto 2) y la carpeta de figuras (punto 3).

## Checklist

- [x] 1. Código del Objetivo 1 en `streaming-infra/` (recuperado de `ProcessingModule`; los 4 CSV se regeneran idénticos desde `results/raw/`). Falta: correr de nuevo el criterio de aceptación con `PRODUCER_PROFILE`.
- [~] 2. `revision-paper-poda` ya está en `main` (ambas ramas apuntan al mismo commit); falta decidir sobre `multi_runs_big`.
- [ ] 3. Programas de figuras en `thesis_figures/` con rutas relativas.
- [ ] 4. *Release* con `best.pt` o README corregido.
- [ ] 5. Licencia.
- [ ] 6. README actualizado.
- [ ] Al terminar: actualizar la tabla del Anexo A de la tesis con las carpetas nuevas.
