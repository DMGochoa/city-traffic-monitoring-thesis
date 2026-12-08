# plate-sensor-prototype — prototipo de sensor de placas (2025)

Segunda iteración del pipeline de lectura de placas, entre el prototipo inicial de 2024
([`plate-recognition/`](../plate-recognition)) y la versión final usada en la tesis
([`plate-detection/`](../plate-detection) + [`plate-ocr/`](../plate-ocr)). Se conserva como antecedente; los
resultados de la tesis **no** salen de esta carpeta.

Simula una cámara/sensor sobre un video: detecta vehículos (YOLOv8l), detecta placas dentro de cada vehículo (YOLOv8
entrenado), hace seguimiento con DeepSORT (`deep-sort-realtime`) y lee la placa con Tesseract. Escribe un JSON por
frame procesado y, opcionalmente, un video anotado.

## Estructura

| Ruta | Qué contiene |
|---|---|
| `src/main.py` | Punto de entrada (`python -m src.main`), lee `configs/pipeline.yml`. |
| `src/pipelines/` | `sensor_pipeline.py` (simulador), `vehicle_plate_pipeline.py`, `license_plate_pipeline.py`. |
| `src/detection/`, `src/tracking/`, `src/ocr/` | YOLO, DeepSORT y OCR con Tesseract (modos `basic`/`segmented`/`auto`). |
| `src/domain/`, `src/services/`, `src/utils/` | Entidades, lectura/escritura de video y JSON, configuración. |
| `models/scripts/` | Entrenamiento YOLOv8 y utilidades para combinar/filtrar datasets. |
| `models/license_plate.yaml` | Definición del dataset de placas usado en el entrenamiento. |
| `Dockerfile` | Imagen CUDA para correr el sensor de forma aislada. |

## Lo que no está

Por tamaño se excluyeron los videos (`data/raw/*.mp4`), los datasets de Roboflow, los pesos (`*.pt`, incluidos
`yolov8l.pt` y `license_plate_detector2/weights/best.pt` que pide `configs/pipeline.yml`) y los resultados generados.
La copia local de `nwojke/deep_sort` (GPL-3.0) tampoco se incluye: el código usa el paquete `deep-sort-realtime`.

`requirements.txt` es el congelado del entorno original; incluye dependencias experimentales (DeepSeek-VL2, Qwen-VL)
que el pipeline no necesita.
