# plate-ocr

Módulo de extracción y reconocimiento de placas a partir de un video, con comparación de tres motores de OCR (Tesseract, EasyOCR y un modelo Gemma multimodal vía LM Studio) y un módulo de revisión manual para evaluar el desempeño de cada uno.

Pertenece al **Objetivo 1** de la tesis: completar la cadena detección → seguimiento → OCR.

## Estructura

```
plate-ocr/
├── config/config_ocr.yaml    Defaults (paths, thresholds, tracker, OCR opts)
├── data/
│   ├── raw/                  Videos de entrada (carros.mp4)
│   ├── trusted/              crops/ + tracks.csv (mejor crop por placa única)
│   └── refined/              predictions.csv, reviewed.csv, evaluation_report.{json,tex}
└── src/
    ├── extract_crops.py      Pipeline 1: video → tracking → crops
    ├── ocr_engines.py        Wrappers de los 3 motores
    ├── run_ocr.py            Pipeline 2: crops → predicciones de los 3 motores
    ├── review_gui.py         Pipeline 3: GUI tkinter para etiquetar ground truth
    ├── evaluate_ocr.py       Pipeline 4: métricas comparativas por motor
    └── utils.py              normalize_colombian_plate, CER, validate_plate
```

## Setup

```powershell
# Instalar dependencias nuevas
venv\Scripts\pip install -r plate-ocr\requirements_ocr.txt

# Tesseract OCR (binario externo, requerido por pytesseract)
# Descargar instalador para Windows: https://github.com/UB-Mannheim/tesseract/wiki
# Por defecto se instala en C:\Program Files\Tesseract-OCR\

# LM Studio (para el motor Gemma)
# 1. Instalar LM Studio
# 2. Descargar un modelo multimodal (Gemma 3 12B/4B u otro)
# 3. Iniciar el servidor (Local Server tab)
# 4. Copiar plate-ocr/.env.example a plate-ocr/.env y editar:
copy plate-ocr\.env.example plate-ocr\.env

# Copiar el video de entrada
copy plate-detection\carros.mp4 plate-ocr\data\raw\carros.mp4
```

## Flujo de uso

```powershell
# 1. Extraer un crop por placa única (ByteTrack + best-per-id)
venv\Scripts\python plate-ocr\src\extract_crops.py

# 2. Correr OCR con los 3 motores
venv\Scripts\python plate-ocr\src\run_ocr.py
#   o solo dos si LM Studio no está prendido:
venv\Scripts\python plate-ocr\src\run_ocr.py --engines tesseract,easyocr

# 3. Etiquetar manualmente (abre ventana tkinter)
venv\Scripts\python plate-ocr\src\review_gui.py

# 4. Reporte comparativo (consola + JSON + tabla LaTeX)
venv\Scripts\python plate-ocr\src\evaluate_ocr.py
```

Cada script es **idempotente**: re-ejecutar no duplica trabajo, solo procesa lo pendiente.

## Notas

- Las placas colombianas siguen el patrón `XXX###` (3 letras + 3 dígitos).
- El reporte LaTeX (`data/refined/evaluation_report.tex`) usa el mismo formato que las tablas de `output/tables/`, listo para `\input{}` desde `tesis_Diego.tex`.
- Las imágenes nunca salen de la máquina: LM Studio corre local.
