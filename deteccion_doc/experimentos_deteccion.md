# Experimento de detección de placas — sección EXPERIMENTOS

> Documenta **cómo se diseñó y montó** el experimento de entrenamiento del detector. Los **resultados** están en [`output/`](../output/).

## Diseño del experimento

**Objetivo**: entrenar un modelo de detección que localice placas vehiculares en escenas urbanas con precisión y velocidad suficientes para alimentar la cadena posterior de seguimiento y OCR.

**Hipótesis de trabajo**: el *fine-tuning* desde pesos COCO converge más rápido y a mejor solución que entrenar desde cero. Las representaciones de bajo nivel (bordes, texturas) son transferibles a placas porque COCO comparte el dominio (escenas urbanas, iluminación natural, escalas comparables).

**Diseño**: entrenamiento supervisado controlado.
- Una arquitectura: YOLOv8m.
- Conjunto de datos fijo con particiones explícitas train/valid/test.
- Protocolo de optimización predefinido.
- *Early stopping* para evitar sobreajuste y gasto computacional.

![Pipeline experimental](figures/pipeline_experimento_deteccion.png)

## Conjunto de datos

Conjunto público **license-plate-recognition-rxg4e v4** alojado en Roboflow Universe. Formato YOLO, una sola clase (`plate`), particiones predefinidas que se respetan tal cual.

| Partición | Imágenes | Uso |
|---|---|---|
| `train` | 21 173 | Optimización de pesos |
| `valid` | 2 046 | Selección del mejor modelo (*early stopping*) |
| `test` | 1 019 | Evaluación final no sesgada |
| **Total** | **24 238** | |

Las imágenes vienen a 640×640 con augmentaciones offline ×3 ya aplicadas por Roboflow. Config: `plate-detection/config/config_plate.yaml`.

## Arquitectura y estrategia

**Modelo**: YOLOv8m de la familia [ultralytics/yolov8](https://github.com/ultralytics/ultralytics) (~25.9 M parámetros).

**Estrategia**: transferencia de conocimiento desde COCO.
- Pesos iniciales: `yolov8m.pt` (distribuidos por Ultralytics).
- **Sin congelar capas** — toda la red se fine-tunea (COCO incluye vehículos, dominios visualmente cercanos).

**Callback de gestión de memoria** (`on_model_save` en `main.py:17`):
```python
def on_model_save(trainer):
    torch.cuda.empty_cache()
    gc.collect()
```
Se dispara después de cada escritura de checkpoint (`last.pt`, `best.pt`, `epochN.pt`) para liberar memoria GPU y permitir trayectorias largas en GPU de gama media.

## Configuración del entrenamiento

Configuración exacta preservada en `runs/plate_train/args.yaml`.

### Bucle de entrenamiento

| Parámetro | Valor |
|---|---|
| Épocas máximas | 100 |
| Paciencia (early stopping) | 25 |
| Tamaño de lote | 24 |
| Resolución entrada | 640 × 640 |
| AMP (precisión mixta) | habilitada |
| Caché de imágenes | disco |
| Semilla / determinismo | 0 / `deterministic=true` |

### Optimizador

| Parámetro | Valor |
|---|---|
| Selección | `auto` (resuelto a SGD por Ultralytics) |
| `lr0` | 0.01 |
| `lrf` | 0.01 |
| Momento | 0.937 |
| Weight decay | 0.0005 |
| Warmup epochs | 3.0 |

### Función de pérdida (pesos)

| Componente | Peso |
|---|---|
| `box` (regresión de bbox) | 7.5 |
| `cls` (clasificación) | 0.5 |
| `dfl` (distribution focal loss) | 1.5 |

### Aumentos de datos

| Aumento | Valor |
|---|---|
| `mosaic` | 1.0 (desactivado en las últimas 10 épocas) |
| `fliplr` | 0.5 |
| HSV (h, s, v) | 0.015 / 0.7 / 0.4 |
| Escala / traslación / rotación | 0.5 / 0.1 / 0 |
| Adicionales | RandAugment + erasing (0.4) |

> **`close_mosaic=10`**: las primeras épocas se benefician de mosaic agresivo para generalizar, pero las últimas se ajustan mejor a la distribución real sin él (recomendación oficial de Ultralytics).

### Checkpoints

- `save_period=10` → `epoch10.pt`, `epoch20.pt`, … como backups.
- `best.pt` y `last.pt` se actualizan cada época.
- **Reanudación automática**: `main.py` detecta `last.pt` y reanuda; se puede interrumpir el entrenamiento sin pérdida de estado.

## Protocolo de evaluación

Se ejecuta `model.val()` sobre `valid` y `test` para obtener:

| Métrica | Significado |
|---|---|
| **Precisión / Recall (B)** | Calculados a IoU=0.7 sobre cajas (modo `box`) |
| **mAP@0.5** | mAP a umbral IoU ≥ 0.5 — calidad de localización aproximada |
| **mAP@0.5:0.95** | mAP promediado sobre IoU 0.5→0.95 paso 0.05 — métrica oficial COCO |
| **Fitness** | Combinación ponderada usada como criterio único de early stopping |
| **Velocidad** | preprocess + inference + postprocess (ms/img) |

Resultados se guardan en `runs/plate_eval_val/` y `runs/plate_eval_test/`. `main.py` extrae las métricas clave a `metrics_summary.json` en cada carpeta.

**Rol dual de `valid`**: durante el entrenamiento alimenta el early stopping; al final se vuelve a evaluar con `best.pt` para reportar. **`test` queda intocada hasta la evaluación final** — es la medida no sesgada.

## Entorno

| Componente | Versión |
|---|---|
| Sistema operativo | Windows 11 Pro |
| GPU | NVIDIA RTX 4060 Ti (16 GB) |
| CUDA | 12.1 |
| Python | 3.11 |
| PyTorch | 2.1.2 |
| Ultralytics | 8.1.3 |
| OpenCV (`opencv-python`) | 4.9.0.80 |
| NumPy | 1.26.4 |
| PyYAML | 6.0.1 |

Lista completa: `requirements.txt` en la raíz.

## Reproducibilidad

```powershell
.\venv\Scripts\python plate-detection\main.py
```

El script:
1. Descarga `yolov8m.pt` si no existe.
2. Entrena hasta 100 épocas o hasta disparar early stopping.
3. Evalúa el mejor `best.pt` sobre `valid` y `test`.
4. Guarda `metrics_summary.json` en cada carpeta de evaluación.

Si se interrumpe, re-ejecutar el mismo comando reanuda desde `last.pt`.
