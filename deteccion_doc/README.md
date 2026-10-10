# deteccion_doc/ — Documentación del experimento de detección (sección EXPERIMENTOS)

Esta carpeta documenta **cómo se diseñó y montó** el experimento de entrenamiento del detector de placas.
Los **resultados** del experimento están en [`../output/`](../output/).

## Contenido

- `experimentos_deteccion.tex` — texto LaTeX listo para `\input{deteccion_doc/experimentos_deteccion.tex}` en la sección `\section{EXPERIMENTOS}` de `tesis_Diego.tex`.
- `experimentos_deteccion.md` — versión espejo en Markdown para lectura rápida.
- `figures/pipeline_experimento_deteccion.png` — diagrama de bloques del pipeline de entrenamiento.

## Estructura del .tex

Genera siete subsecciones dentro de `\section{EXPERIMENTOS}`:

1. **Diseño del experimento de detección** — objetivo, hipótesis (transfer learning > from scratch), diseño supervisado controlado.
2. **Conjunto de datos** — Roboflow `license-plate-recognition-rxg4e v4`, particiones train/valid/test (21 173 / 2 046 / 1 019).
3. **Arquitectura y estrategia de aprendizaje** — YOLOv8m, fine-tuning desde COCO, callback de gestión de memoria.
4. **Configuración del entrenamiento** — tabla de hiperparámetros agrupados (bucle, optimizador, pérdida, aumentos, checkpoints).
5. **Protocolo de evaluación** — precisión, recall, mAP@0.5, mAP@0.5:0.95, fitness, velocidad; rol dual de valid.
6. **Entorno de ejecución** — hardware, software, versiones.
7. **Reproducibilidad** — un solo comando.

## Cómo regenerar el diagrama

```powershell
.\venv\Scripts\python plate-detection\build_deteccion_doc_figures.py
```

## Cómo integrar en la tesis

En la sección `\section{EXPERIMENTOS}` (línea 446 de `tesis_Diego.tex`):

```latex
\section{EXPERIMENTOS}
\input{deteccion_doc/experimentos_deteccion.tex}
\input{ocr_doc/experimentos_ocr.tex}
```

> Dependencias del preámbulo: `graphicx`, `float`, `enumitem` (para
> `\begin{description}[leftmargin=2em]`). Si `enumitem` no está disponible,
> reemplazar por `\begin{description}` plano sin la opción.

## Documentos relacionados

| Documento | Cubre | Va en sección |
|---|---|---|
| `deteccion_doc/experimentos_deteccion.tex` | Cómo se entrenó el detector (este) | `\section{EXPERIMENTOS}` |
| `ocr_doc/experimentos_ocr.tex` | Cómo se diseñó la comparación de OCR | `\section{EXPERIMENTOS}` |
| `output/objetivo_1_secciones.tex` | Resultados del detector | `\section{RESULTADOS}` + `\section{ANÁLISIS}` |
| `output2/objetivo_1_ocr_secciones.tex` | Resultados del OCR | `\section{RESULTADOS}` + `\section{ANÁLISIS}` |
