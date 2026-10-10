# ocr_doc/ — Documentación del experimento de OCR (sección EXPERIMENTOS de la tesis)

Esta carpeta documenta **cómo se diseñó y montó** el experimento de OCR.
Los **resultados** del experimento están en [`../output2/`](../output2/).

## Contenido

- `experimentos_ocr.tex` — texto LaTeX listo para `\input{ocr_doc/experimentos_ocr.tex}` en la sección `\section{EXPERIMENTOS}` de `tesis_Diego.tex`.
- `experimentos_ocr.md` — versión espejo en Markdown para lectura rápida.
- `figures/pipeline_experimento.png` — diagrama de bloques del pipeline experimental.

## Estructura del .tex

Genera seis subsecciones dentro de `\section{EXPERIMENTOS}`:

1. **Diseño del experimento** — objetivo, hipótesis, diseño comparativo controlado.
2. **Conjunto de evaluación** — video, parámetros del detector, 27 placas únicas.
3. **Motores de OCR evaluados** — los 4 motores, configuraciones, normalización al formato colombiano.
4. **Implementación del pipeline** — los 4 scripts, idempotencia, comunicación por CSV.
5. **Protocolo de evaluación** — métricas (accuracy, CER, recall vacíos, latencia), protocolo del ground truth.
6. **Entorno de ejecución** — hardware, software, versiones.
7. **Reproducibilidad** — comandos para replicar.

## Cómo regenerar el diagrama

```powershell
.\venv\Scripts\python plate-ocr\build_ocr_doc_figures.py
```

## Cómo integrar en la tesis

En la sección `\section{EXPERIMENTOS}` (línea 446 de `tesis_Diego.tex`):

```latex
\section{EXPERIMENTOS}
% ... contenido previo de experimentos (detección)
\input{ocr_doc/experimentos_ocr.tex}
```

> Dependencias del preámbulo: `graphicx`, `float`, `enumitem` (para el `\begin{description}[leftmargin=2em]`). Si `enumitem` no está disponible, reemplazar por un `\begin{description}` plano.
