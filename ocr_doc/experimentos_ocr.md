# Experimento de OCR comparativo — sección EXPERIMENTOS

> Documenta **cómo se diseñó y montó** el experimento de OCR. Los **resultados** están en [`output2/`](../output2/).

## Diseño del experimento

**Objetivo**: comparar empíricamente cuatro motores distintos de OCR aplicados a placas vehiculares colombianas extraídas de un video real, e identificar el que ofrece la mejor combinación de accuracy, robustez y latencia.

**Hipótesis de trabajo**: un modelo multimodal grande (Gemma 4) o un modelo especializado en OCR (OLMoCR) puede superar a las soluciones clásicas (Tesseract, EasyOCR) en placas reducidas/degradadas, a costa de mayor latencia.

**Diseño**: estudio comparativo controlado.
- Todos los motores procesan el **mismo** conjunto de imágenes.
- Bajo las **mismas** condiciones de hardware.
- Evaluados contra un **único** ground truth manual.

![Pipeline experimental](figures/pipeline_experimento.png)

## Conjunto de evaluación

| Característica | Valor |
|---|---|
| Video de entrada | `carros.mp4`, vía urbana de Pereira |
| Resolución | 1280 × 720 |
| Frames totales | 2 059 |
| Detector usado | YOLOv8m fine-tuned (`runs/plate_train/weights/best.pt`) |
| Umbral confianza | 0.5 |
| Tracker | ByteTrack (`bytetrack.yaml`) |
| Criterio mejor crop | `score = conf × √área` |
| Padding bbox | 5 % |
| **Placas únicas extraídas** | **27** |
| Área mínima / máxima / mediana | 904 / 17 334 / 7 453 px² |

Las placas evaluadas **no se eligieron manualmente** sino que se derivan del proceso de detección — el conjunto refleja las condiciones reales de operación del sistema y evita sesgos de muestreo.

## Motores evaluados

Los cuatro motores se eligen para cubrir el espectro de soluciones: clásica, neuronal especializada, multimodal generalista, multimodal especializada.

Todos se invocan a través de una interfaz uniforme `OCREngine.predict(image_path) → OCRResult` implementada en `plate-ocr/src/ocr_engines.py`.

| Motor | Tipo | Configuración |
|---|---|---|
| **Tesseract 5.5** | Clásico (binario externo) | `--psm 7`, whitelist `[A-Z0-9]`, preprocesamiento (grayscale + autocontrast + upscale a 100 px) |
| **EasyOCR 1.7.2** | CRNN + detector | Idioma `en`, GPU habilitado, selección del detection de mayor score |
| **Gemma 4 E2B** | LLM multimodal con thinking (2B) | LM Studio, `max_tokens=512`, T=0 |
| **OLMoCR 2 7B** | LLM especializado en OCR (7B) | LM Studio, `max_tokens=256`, T=0 |

Los dos LLM reciben la imagen en base64 (`data URI`) con un **prompt común en español** que pide la placa `XXX###` o cadena vacía. La configuración del servidor LM Studio se controla por `.env` y el modelo específico por `config_ocr.yaml`.

### Normalización al formato colombiano

Cada predicción cruda pasa por una normalización posicional:

1. Convertir a mayúsculas; filtrar a `[A-Z0-9]`.
2. **Cap defensivo**: si quedan > 15 caracteres, descartar (mitiga alucinaciones de LLM tipo "eco del prompt").
3. Buscar una ventana de 6 caracteres cuyos primeros 3 puedan ser letras (corrigiendo `0→O`, `1→I`, `5→S`, etc.) y los últimos 3 dígitos (transformación inversa).
4. Si ninguna ventana cumple `[A-Z]{3}\d{3}`, devolver `''`.

Esta normalización es **el mismo filtro defensivo para los 4 motores**.

## Pipeline implementado

Cuatro scripts independientes en `plate-ocr/src/` que se comunican únicamente a través de CSV en disco:

| Script | Salida | Idempotencia |
|---|---|---|
| `extract_crops.py` | `data/trusted/tracks.csv` + PNGs | `--force` regenera todo |
| `run_ocr.py` | `data/refined/predictions.csv` | salta `(crop, engine)` ya presentes; `--engines` para subconjunto |
| `review_gui.py` | `data/refined/reviewed.csv` | salta crops ya etiquetados |
| `evaluate_ocr.py` | `evaluation_report.{json,tex}` | reescribe siempre |

Esta separación garantiza:
- **Idempotencia**: re-ejecutar no duplica trabajo.
- **Trazabilidad**: cada artefacto intermedio es inspeccionable.
- **Flexibilidad**: cada etapa puede repetirse sin recorrer las anteriores.

## Métricas calculadas

Sobre los **108 pares** `(crop, motor)` = 27 × 4:

- **Accuracy exacto**: fracción de pares con predicción normalizada idéntica al GT. Considera correctos tanto los `(no vacío, no vacío)` iguales como los `(vacío, vacío)`.
- **CER (Character Error Rate)**: distancia de Levenshtein dividida por `len(GT)`. Captura la *magnitud* del error: un error de 1 carácter da CER ≈ 0.167; un fallo total da CER ≥ 1.0.
- **Recall de vacíos**: de los crops con GT vacío, proporción donde el motor también devolvió vacío. Mide capacidad de *no inventar* placas.
- **Latencia promedio**: `time.perf_counter()` alrededor de la llamada al motor (incluye base64/HTTP en LLM, excluye init del modelo que es one-shot).

## Protocolo del ground truth

Etiquetado manual estricto con la GUI tkinter:

- El evaluador (autor de la tesis) observa cada crop individualmente.
- Las predicciones de los 4 motores se muestran **en gris** debajo (visibles pero no editables) — útiles como pista pero no anclan al evaluador.
- El campo de entrada inicia **vacío** en cada crop (evita el sesgo de "aceptar sugerencia").
- Si la placa no es legible con confianza, se registra cadena vacía.
- Validación visual: fondo verde si el input cumple `XXX###`, rojo si no.
- Cada respuesta se persiste inmediatamente: cerrar y reabrir continúa donde quedó.

## Entorno

| Componente | Versión |
|---|---|
| Hardware | NVIDIA RTX 4060 Ti 16 GB, Windows 11 Pro |
| Python | 3.11 |
| PyTorch | 2.1.2 (CUDA 12.1) |
| Ultralytics | 8.1.3 |
| OpenCV (`opencv-python-headless`) | 4.10.0.84 |
| NumPy | 1.26.4 |
| Tesseract (binario) | 5.5.0 |
| pytesseract | 0.3.13 |
| EasyOCR | 1.7.2 |
| `openai` (cliente) | 2.37 |
| LM Studio | servidor local (API compatible OpenAI) |
| Modelo Gemma | `google/gemma-4-e2b` |
| Modelo OLMoCR | `allenai/olmocr-2-7b` |

Lista completa: `plate-ocr/requirements_ocr.txt`.

**Privacidad**: toda la inferencia ocurre localmente; las imágenes de placas nunca se envían a servicios externos.

## Reproducibilidad

```powershell
.\venv\Scripts\python plate-ocr\src\extract_crops.py
.\venv\Scripts\python plate-ocr\src\run_ocr.py
.\venv\Scripts\python plate-ocr\src\review_gui.py
.\venv\Scripts\python plate-ocr\src\evaluate_ocr.py
```

Requiere: pesos `runs/plate_train/weights/best.pt`; LM Studio prendido con los modelos cargados; ~5 minutos de interacción humana para el etiquetado.
