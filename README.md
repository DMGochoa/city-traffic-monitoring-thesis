# city-traffic-monitoring

Código de la tesis de Maestría (UTP) de Diego Moreno: *metodología para el diseño de la infraestructura de Big Data orientada a la administración de múltiples cámaras en un sistema de gestión de tráfico de ciudad inteligente*.

## Mapa del repositorio por objetivo

| Objetivo de la tesis | Carpeta | Qué contiene |
|---|---|---|
| **1. Infraestructura de streaming** (Kafka → Spark Structured Streaming → Delta Lake) | [`streaming-infra/`](streaming-infra) | Productores (configuraciones B y C), consumidores Spark, API, `docker-compose`, orquestación del barrido, resultados crudos y programas que generan tablas y figuras. Ver su README. |
| **2. Detección de placas** (YOLOv8m) | [`plate-detection/`](plate-detection) | Entrenamiento (`main.py`), evaluación (`evaluate.py`), prueba en video y scripts de figuras. Config en `config/config_plate.yaml`. |
| | [`runs/`](runs) | Métricas y curvas del entrenamiento `plate_train` y evaluaciones en val/test (sin pesos). |
| | [`deteccion_doc/`](deteccion_doc) | Informe del experimento de detección (md/tex + figuras). |
| **2. Seguimiento + OCR** (Tesseract, EasyOCR, Gemma vía LM Studio) | [`plate-ocr/`](plate-ocr) | Pipeline video → tracking → recortes → OCR → revisión manual → evaluación. Ver su README. |
| | [`ocr_doc/`](ocr_doc) | Informe del estudio comparativo de motores OCR. |
| **3. Consultas analíticas** | [`simulation/`](simulation) | Simulador de tráfico sobre la red vial de Pereira (OSMnx) que genera el dataset sintético de detecciones. |
| | [`analytics/`](analytics) | Benchmark PostgreSQL indexado vs Apache Spark (cargas W1–W5, escalas, cluster). |
| | [`analytics_results/`](analytics_results) | Tablas, figuras y reporte de resultados del benchmark. |
| | [`specs/`](specs) | Especificaciones de la simulación y del benchmark. |
| Prototipo inicial (2024) | [`plate-recognition/`](plate-recognition) | Primer pipeline detección + SORT + lectura de placas (incluye `sort/` de A. Bewley, licencia GPL-3.0). |
| Prototipo de sensor (2025) | [`plate-sensor-prototype/`](plate-sensor-prototype) | Segunda iteración: YOLOv8 vehículos + placas, DeepSORT y Tesseract sobre video (sin pesos ni videos). |

Infraestructura de apoyo: `docker-compose.yml` (PostgreSQL 16 y cluster Spark para el benchmark) y `requirements.txt`. El Objetivo 1 tiene su propio `streaming-infra/docker-compose.yml` (Kafka, Spark Streaming, API y observabilidad).

## Lo que NO está en el repositorio

Por tamaño se excluyen (ver `.gitignore`):

- **Dataset de placas** (`plate-detection/datasets/`, ~29 GB): *License Plate Recognition v4* de Roboflow. `data.yaml` y los README indican la fuente.
- **Dataset sintético** (`data/`, ~11 GB): se regenera con `python -m simulation.main` (ver [`simulation/README.md`](simulation/README.md)).
- **Pesos de modelos** (`*.pt`): el detector final `runs/plate_train/weights/best.pt` se publica en *Releases*.
- **Videos** (`*.mp4`) y comprimidos (`*.zip`).

## Instalación rápida

```bash
python -m venv venv
venv/Scripts/pip install -r requirements.txt            # detección, simulación, benchmark
venv/Scripts/pip install -r plate-ocr/requirements_ocr.txt
cp plate-ocr/.env.example plate-ocr/.env                 # configuración de LM Studio
docker compose up -d                                     # PostgreSQL / Spark para analytics
```
