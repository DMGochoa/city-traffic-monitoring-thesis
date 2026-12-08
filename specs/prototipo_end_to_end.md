# Spec: prototipo de extremo a extremo de la arquitectura objetivo

Fecha: 8-dic-2026. Documento de contexto para una sesión nueva que no conoce la historia del proyecto.
Responde al **comentario #2 del segundo jurado** (J. D. Echeverry): demostrar con un prototipo la integración funcional
de extremo a extremo; dejarla como trabajo futuro limita el cumplimiento del objetivo general.

El objetivo de la sesión es **construir el prototipo, correrlo, registrar resultados reproducibles** y dejar listo el
material para incorporarlo a la tesis. La edición del documento LaTeX puede hacerse en esa misma sesión o en otra
(ver sección 10).

---

## 1. Rutas

| Qué | Ruta |
|---|---|
| Repositorio de código (público) | `C:\Users\diego\OneDrive\Documents\Projects\Tesis` · remoto `DMGochoa/city-traffic-monitoring-thesis`, rama `main` (commit base `405e818`) |
| Documento LaTeX de la tesis | `C:\Users\diego\OneDrive\Documents\Projects\Latex\Anteproyecto_Maestria_Diego_Moreno 2\tesis_Diego.tex` |
| Guía de compilación de la tesis | `...\Anteproyecto_Maestria_Diego_Moreno 2\CLAUDE.md` (compila en Docker; **siempre** `make clean && FILE=tesis_Diego.tex make build`) |
| Seguimiento de los comentarios del jurado | `...\Anteproyecto_Maestria_Diego_Moreno 2\revision_jurado2\00_tabla_comentarios.md` (9 de 10 listos; falta el #2) |
| Pesos del detector (no versionados, 52 MB) | `Tesis\runs\plate_train\weights\best.pt` (existe en el equipo Windows; hay que copiarlo al equipo donde se corra) |
| Video de prueba (no versionado) | `Tesis\plate-detection\carros.mp4` (el mismo de la evaluación de OCR) |
| Otros specs | `Tesis\specs\pendientes_repositorio.md`, `simulation.md`, `analytics_benchmark.md` |

Equipos disponibles para el usuario: Windows (este, con GPU usada para el OCR), un PC con Linux (donde corrió el
Objetivo 1) y un Mac mini M4 de 24 GB (donde corrió el benchmark del Objetivo 3). **Preguntar al usuario en cuál se
correrá el prototipo** antes de fijar `device`, imágenes Docker y rutas.

---

## 2. Qué dice hoy la tesis (lo que hay que cambiar)

- Conclusiones (`tesis_Diego.tex`, ~l. 1362): «cada capa se caracterizó en un experimento independiente (eventos
  sintéticos en el Objetivo 1, un video procesado fuera de línea en el Objetivo 2 y un histórico simulado en el
  Objetivo 3), y la integración de las tres se diseñó y se argumenta, pero no se ejecutó de extremo a extremo».
- Resultados del Obj. 1: «el rendimiento de extremo a extremo de la arquitectura queda sin caracterizar»; solo se midió
  lo que el broker acepta (no lo que Spark procesa ni lo que se persiste en Delta).
- Trabajo futuro: integrar los tres componentes con topología *edge-cloud* sobre cámaras reales.
- La contribución se describe como una **arquitectura híbrida tipo Lambda**: capa de velocidad Kafka + Spark Structured
  Streaming (Obj. 1) que ingiere los eventos de la cadena de visión (Obj. 2); capa de servicio con PostgreSQL indexado
  para consultas operativas y Spark para analítica masiva por lotes (Obj. 3).

El prototipo debe **ejecutar esa arquitectura**, no rediseñarla.

---

## 3. Piezas existentes y sus contratos

### 3.1 Objetivo 2 — visión (`plate-detection/`, `plate-ocr/`)

- Detector YOLOv8m (`best.pt`, mAP@0.5 ≈ 0.99 en prueba) + ByteTrack vía Ultralytics `model.track(persist=True)`.
  Config: `plate-ocr/config/config_ocr.yaml` (`confidence 0.5`, `imgsz 640`, `tracker bytetrack.yaml`,
  `crop.padding_ratio 0.05`, `crop.min_pixels 800`).
- `plate-ocr/src/extract_crops.py`: video → seguimiento → **mejor recorte por `track_id`** → `data/trusted/tracks.csv`
  (`track_id, frame_best, conf, area, x1, y1, x2, y2, crop_path`). Trabaja **por lotes**: espera al final del video.
- `plate-ocr/src/ocr_engines.py`: clases `TesseractEngine`, `EasyOcrEngine` y motores LM Studio (Gemma, OLMoCR)
  con `predict(image_path) -> OCRResult`.
- `plate-ocr/src/utils.py`: `normalize_colombian_plate`, `validate_plate`, `cer`.
- Verdad de referencia: `plate-ocr/data/refined/reviewed.csv` (27 recortes, 21 legibles).
- Resultados de la tesis (Tabla de OCR): EasyOCR 67.5 ms/recorte, exactitud 0.593 (27) / 0.476 (21);
  OLMoCR 522.6 ms, CER 0.086; Gemma 2 898.9 ms, exactitud 0.815 / 0.762; Tesseract 114.1 ms.
  La tesis propone **EasyOCR en línea + OLMoCR como segunda opinión asíncrona**, sin evaluar.

### 3.2 Objetivo 1 — streaming (`streaming-infra/`)

- `docker-compose.yml` (proyecto `processingmodule`): Zookeeper, Kafka (`confluentinc/cp-kafka`, 1 broker,
  `KAFKA_NUM_PARTITIONS 3`, listener interno `kafka:29092`, externo `localhost:9092`), productor y consumidor
  escalables, API FastAPI, Thrift Server, Loki/Promtail/Grafana.
- Evento actual `src/models/plate_event.py`:
  `plate_number, timestamp (ISO), confidence, latitude, longitude, camera_id` — **sintético**, placa con formato
  ecuatoriano `ABC-1234`, coordenadas de Ecuador, `camera_id` tipo `CAM_042`.
- Productor: perfiles B/C por `PRODUCER_PROFILE` (C = `batch_size` 128 KB, `linger_ms` 20, `lz4`, asincrónico).
  Clave Kafka = placa.
- Consumidor `src/consumer/spark_processor.py` (Spark 3.5.0, bitnami): `readStream` de Kafka, 4 consultas:
  eventos crudos y sospechosos → Delta (`/tmp/processed/...`, trigger 10 s / 5 s), estadísticas por ventana
  (`window 30 s / 10 s`, watermark 1 min) y métricas en consola. Registra progreso por microlote en
  `/tmp/consumer_metrics.csv` (listener `_QueryProgressLogger`). **Las tablas Delta no están particionadas por tiempo.**
- Resultados de la tesis: estable hasta 25 000 ev/s; máximo aceptado 52 000–55 500 ev/s (config. C, 3 productores).

### 3.3 Objetivo 3 — analítica (`simulation/`, `analytics/`)

- Dataset simulado sobre Pereira (`simulation/`), Parquet particionado `year/month/day/hour`. Esquema (ver
  `specs/simulation.md`): `timestamp (UTC), camera_id uint16, plate string (ABC123), vehicle_id, node_id, edge_id,
  speed_kmh, vehicle_type, vehicle_color, heading_deg, year, month, day, hour`.
- `analytics/`: cargas W1 (conteo por cámara y hora), W2 (histograma de velocidad por tipo), W3 (trayectoria de una
  placa), W4 (misma placa en cámaras distintas en < 120 s), W5 (itemsets: FP-Growth en Spark, *self-join* en
  PostgreSQL). Motores en `analytics/engines/` (Spark lee con `basePath`; PostgreSQL con tabla `detections`
  particionada por mes e índices `(plate, ts)`, `(camera_id, ts)`, `(ts)`). Loader `analytics/loaders/postgres_loader.py`.
- `docker-compose.yml` raíz: PostgreSQL 16 (`tesis:tesis@localhost:5432/tesis`, credenciales locales de desarrollo) y
  clúster Spark 3.5.8 standalone, red `tesis-net`.
- Hallazgo clave: con **poda de particiones** (filtrar por las columnas de partición) Spark pierde el piso de ~100 s.
  PostgreSQL gana en consultas selectivas (W1–W3); Spark gana en W4 desde 1 M filas y en el *self-join*; FP-Growth
  cruza con PostgreSQL en ≈ 7.9 M filas. Código de la versión con poda: `analytics/paper_rev/`.

### 3.4 Antecedente (no usar como base)

`plate-sensor-prototype/` (2025): YOLOv8l + DeepSORT + Tesseract, JSON por cuadro. Sirve como referencia de un
sensor que procesa video cuadro a cuadro, pero la tesis usa `plate-detection/` + `plate-ocr/`.

---

## 4. Incompatibilidades que el prototipo debe resolver

1. **Esquemas distintos.** Obj. 1 (placa `ABC-1234`, `camera_id` texto, lat/lon de Ecuador, sin velocidad ni tipo)
   ≠ Obj. 3 (placa `ABC123`, `camera_id` entero, partición horaria, `speed_kmh`, `vehicle_type`). Definir un único
   evento v2 (sección 5.2) y adaptar productor, consumidor y consultas a él.
2. **Obj. 2 es por lotes.** `extract_crops.py` solo emite al final del video. El sensor debe emitir un evento
   **cuando se cierra cada track** (el track deja de verse N cuadros) con su mejor recorte, para que haya latencia
   medible.
3. **`tracks.csv` no tiene tiempo ni cámara.** El evento debe llevar `timestamp` de captura (inicio del video + cuadro
   / fps, o reloj real si se reproduce a tiempo real) y `camera_id`.
4. **Delta sin partición temporal.** Para que W1/W4/W5 aprovechen la poda, el *sink* debe escribir con
   `partitionBy("year","month","day","hour")` (o `event_date`, `hour`).
5. **Dos `docker-compose` y dos redes** (`processingmodule_default` y `tesis-net`) y dos versiones de Spark
   (3.5.0 bitnami / 3.5.8). Unificar en un compose del prototipo o conectar redes de forma explícita.
6. **Un solo video y una cámara.** Una cámara real produce pocos eventos (27 tracks en el video). Para evaluar escala
   hace falta multiplicar cámaras (sección 6, fase F5) y decirlo con claridad en la tesis.

---

## 5. Arquitectura objetivo del prototipo

### 5.1 Flujo

```
[Borde: sensor por cámara]                      [Mensajería]            [Velocidad]                 [Servicio / analítica]
video (carros.mp4, reproducido a fps real)
  → YOLOv8m + ByteTrack (por cuadro)
  → cierre de track → mejor recorte
  → EasyOCR → normalize/validate placa CO
  → evento v2 JSON ──────────────────────→ Kafka "plate-events" ──→ Spark Structured Streaming ──→ Delta/Parquet particionado por hora
                                            (3 particiones,           · parseo + watermark           │
                                             clave = camera_id         · deduplicación (placa,cámara, ├─→ PostgreSQL indexado (foreachBatch JDBC o COPY periódico):
                                             o placa)                    ventana)                      │     W1, W2, W3 operativas
  (opcional) recorte ilegible/baja confianza                         · W4 alertas en streaming       └─→ Spark por lotes con poda: W4 y W5 históricas
  → topic "ocr-second-opinion" → OLMoCR asíncrono → topic "plate-corrections"
```

La segunda opinión con OLMoCR es **opcional**: si se implementa, la tesis puede pasar de «propuesto, sin evaluar» a
«evaluado en el prototipo». Si no, queda igual que hoy.

### 5.2 Evento v2 (propuesta; ajustar si hay razones)

| Campo | Tipo | Origen |
|---|---|---|
| `event_id` | string (uuid) | sensor |
| `camera_id` | int | configuración del sensor |
| `track_id` | int | ByteTrack |
| `plate` | string `ABC123` o vacío | EasyOCR + `normalize_colombian_plate` |
| `plate_valid` | bool | `validate_plate` |
| `ocr_engine`, `ocr_confidence` | string, float | motor |
| `det_confidence` | float | YOLO (`conf` del mejor recorte) |
| `bbox` | `x1,y1,x2,y2` | mejor recorte |
| `capture_ts` | timestamp UTC | tiempo del cuadro del mejor recorte |
| `emit_ts` | timestamp UTC | justo antes de `producer.send` |
| `latitude`, `longitude` | float | posición configurada de la cámara (Pereira) |

Columnas añadidas en Spark: `ingest_ts` (procesamiento), `year, month, day, hour` (de `capture_ts`).
**Nunca** enviar la imagen del recorte por Kafka: solo metadatos (es lo que la tesis argumenta para el borde).

---

## 6. Plan por fases y criterios de aceptación

| Fase | Entregable | Aceptación |
|---|---|---|
| F0. Preparación | Elegir equipo; carpeta `e2e/` (sección 8); copiar `best.pt` y el video fuera del control de versiones; compose unificado que levante Kafka, Spark, PostgreSQL | `docker compose up` sano; topic creado; PostgreSQL responde |
| F1. Sensor de borde | `e2e/sensor/`: reutiliza el detector, ByteTrack, `EasyOcrEngine` y `utils.py` de `plate-ocr` (importar, no copiar); emite evento v2 al cerrar cada track; modo `--realtime` (respeta fps) y `--fast` | Con `carros.mp4`, el número de eventos ≈ número de tracks de `tracks.csv` (27) y las lecturas coinciden con `predictions.csv` de EasyOCR salvo diferencias explicadas |
| F2. Streaming a lago | Consumidor Spark adaptado al evento v2, deduplicación, Delta particionado por hora, *checkpoint* | Eventos producidos = filas escritas (0 pérdidas); se registra el progreso por microlote |
| F3. Servicio y analítica | Carga a PostgreSQL (foreachBatch o COPY cada N s) con los índices del Obj. 3; W1–W5 adaptadas al esquema v2 sobre lo ingerido | W3 devuelve la trayectoria de una placa leída del video; W4 dispara con eventos de prueba en dos cámaras |
| F4. Corrida de punta a punta | Una cámara real (`carros.mp4`) en modo `--realtime`, de punta a punta | Tablas de latencias por etapa y de exactitud de extremo a extremo contra `reviewed.csv` |
| F5. Escala | N sensores simulados: el mismo video con distintos `camera_id` y desfase, o repetición de eventos v2 grabados (*replay*) a tasas crecientes; opcional: mezclar con el histórico simulado de Pereira para que W4/W5 tengan sentido | Curva de latencia de extremo a extremo y tasa sostenida frente a número de cámaras / ev/s; identificar el primer cuello de botella |
| F6. Registro | CSV de resultados, figuras, README de `e2e/`, fila nueva en el Anexo A | Un programa regenera tablas y figuras desde los CSV crudos |

**Honestidad del experimento**: separar con claridad lo medido con video real (F4) de lo medido con cámaras
simuladas o *replay* (F5). No presentar F5 como cámaras reales.

---

## 7. Métricas a registrar

Por evento (archivo `e2e/results/raw/events_<run>.csv`):
`run_id, event_id, camera_id, track_id, plate, plate_valid, capture_ts, ocr_done_ts, emit_ts, kafka_ack_ts,
ingest_ts (Spark), lake_commit_ts (fin del microlote), pg_loaded_ts`.

Latencias derivadas (ms): visión (`ocr_done − capture`), envío (`kafka_ack − emit`), mensajería+Spark
(`ingest − emit`), persistencia (`lake_commit − ingest`), servicio (`pg_loaded − lake_commit`) y total
(`pg_loaded − capture`). Reportar mediana, p95 y máximo. **Los relojes deben ser del mismo equipo** o declarar la
sincronización.

Por corrida (`e2e/results/runs.csv`):
`run_id, mode (realtime|fast|replay), n_cameras, target_eps, duration_s, frames, fps_vision, events_emitted,
events_in_kafka, rows_lake, rows_pg, lost, dup, p50_total_ms, p95_total_ms, gpu, notes`.

Por consulta (`e2e/results/queries.csv`), mismas columnas que `analytics/results/results.csv`:
`engine, scale, workload, repeat, elapsed_s, rowcount, ts_run, preview, error`.

Exactitud de extremo a extremo: placas en PostgreSQL vs `reviewed.csv` (exactitud sobre 27 y sobre 21 legibles, CER),
para mostrar que la integración no degrada lo medido en el Obj. 2.

Recursos (opcional, recomendado): `docker stats` muestreado cada segundo (CPU, memoria por contenedor) y uso de GPU.

---

## 8. Estructura propuesta en el repositorio

```
e2e/
├── README.md                  procedimiento, equipo usado, cómo reproducir
├── docker-compose.yml         Kafka + Spark + PostgreSQL (+ Grafana opcional)
├── config/e2e.yaml            cámaras (id, lat/lon), rutas a best.pt y video, tasas de F5
├── schema/plate_event_v2.json
├── sensor/                    F1 (importa plate-ocr/src)
├── streaming/                 F2 (parte de streaming-infra/src/consumer)
├── serving/                   F3 (carga a PostgreSQL; adapta analytics/workloads)
├── scripts/run_e2e.sh|.ps1    F4 y F5
├── build_e2e_outputs.py       CSV crudos → tablas .tex y figuras SVG
└── results/{raw/, figures/, tables/}
```

No modificar el comportamiento de `streaming-infra/`, `plate-ocr/` ni `analytics/` (respaldan resultados ya
publicados): reutilizar importando o copiar y adaptar dentro de `e2e/`.

---

## 9. Restricciones

- **Ley 1581 de 2012**: las placas reales del video son datos personales. No subir recortes, cuadros ni placas leídas
  del video al repositorio público ni a figuras de la tesis sin anonimizar (enmascarar la placa o reemplazarla por un
  identificador). Los CSV crudos de F4 que contengan placas reales van fuera del control de versiones o con la placa
  sustituida por un hash. Ver también la sección 11.
- Commits solo cuando el usuario lo pida; trabajar en una rama (`e2e-prototipo`) y abrir PR a `main`.
- No inventar resultados: toda cifra que vaya a la tesis debe salir de los CSV crudos.
- Las credenciales del compose (`tesis:tesis`, Grafana `admin`) son locales de desarrollo; no exponer puertos fuera
  del equipo.

---

## 10. Integración en la tesis (cuando haya resultados)

Convenciones en `CLAUDE.md` de la carpeta LaTeX: `\caption[corto ≤ 49 caracteres]{largo}`, títulos de nivel 1 en
mayúscula, subsecciones en tipo oración, figuras SVG con `\includesvg[inkscapelatex=false,...]`, y **sin nombres de
archivos, rutas ni llamadas de código en el cuerpo** (comentario #9 del jurado; las remisiones van al
`\hyperref[anx:reproducibilidad]{Anexo~A}`).

| Dónde | Cambio |
|---|---|
| Metodología | Nueva subsección «Integración de extremo a extremo» después de la 3.3 (Objetivo 3): arquitectura del prototipo, evento v2, protocolo de F4 y F5 |
| Resultados | Nueva subsección con latencias por etapa, exactitud de extremo a extremo y curva de escala |
| Análisis y discusión | Primer cuello de botella; comparación con el límite del broker del Obj. 1 (25 000 / ~52 000 ev/s) y con la latencia del OCR |
| Conclusiones (~l. 1362) | Reemplazar «no se ejecutó de extremo a extremo» por lo demostrado y sus límites (una cámara real, el resto simulado); ajustar trabajo futuro |
| 2.5, Tabla 4 (estado del arte) | Revisar la fila «Esta tesis» si cambia algún criterio |
| RESUMEN / ABSTRACT | Añadir una frase con el resultado de extremo a extremo |
| Anexo A | Fila para `e2e/` |
| `revision_jurado2/00_tabla_comentarios.md` | Marcar el #2 como listo y describir lo hecho |

Compilar con `make clean && FILE=tesis_Diego.tex make build` y verificar el `.log` (0 indefinidas, 0 *Overfull*).

---

## 11. Hallazgo pendiente de decisión del usuario

El repositorio público versiona `plate-ocr/data/trusted/crops/track_*.png` (27 recortes de placas reales del video),
`plate-ocr/data/refined/predictions.csv` y `reviewed.csv` (lecturas de esas placas). Bajo la Ley 1581 conviene
retirarlos o anonimizarlos (y, si se quiere borrar del historial, reescribirlo, lo que es una operación destructiva que
requiere confirmación). El prototipo no debe agregar material de este tipo.
