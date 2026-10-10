"""Genera la carpeta `output2/` con figuras, tablas LaTeX y texto de análisis
para llenar las secciones del Objetivo 1 (parte OCR) de la tesis.

Fuente:
    plate-ocr/data/trusted/tracks.csv          (27 placas únicas trackeadas)
    plate-ocr/data/refined/predictions.csv     (81 filas: 27 × 3 motores)
    plate-ocr/data/refined/reviewed.csv        (27 ground truths manuales)
    plate-ocr/data/refined/evaluation_report.json

Uso:
    python plate-ocr/build_ocr_output.py
"""

import csv
import json
from pathlib import Path
from statistics import mean

import matplotlib.pyplot as plt
import numpy as np
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
PLATE_OCR = ROOT / 'plate-ocr'
TRUSTED = PLATE_OCR / 'data' / 'trusted'
REFINED = PLATE_OCR / 'data' / 'refined'
OUTPUT = ROOT / 'output2'

FIG_DIR = OUTPUT / 'figures'
TBL_DIR = OUTPUT / 'tables'
DATA_DIR = OUTPUT / 'data'

ENGINE_ORDER = ['tesseract', 'easyocr', 'gemma', 'olmocr']
ENGINE_LABELS = {
    'tesseract': 'Tesseract',
    'easyocr': 'EasyOCR',
    'gemma': 'Gemma 4 E2B',
    'olmocr': 'OLMoCR 2 7B',
}
ENGINE_COLORS = {
    'tesseract': '#d62728',
    'easyocr': '#1f77b4',
    'gemma': '#2ca02c',
    'olmocr': '#ff7f0e',
}


# ---------------------------------------------------------------------------
# Carga de datos
# ---------------------------------------------------------------------------

def load_csv(path):
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))


def load_data():
    tracks = load_csv(TRUSTED / 'tracks.csv')
    preds = load_csv(REFINED / 'predictions.csv')
    review = load_csv(REFINED / 'reviewed.csv')
    with open(REFINED / 'evaluation_report.json', encoding='utf-8') as f:
        report = json.load(f)
    gt = {r['crop_path']: r['ground_truth'] for r in review}
    preds_by_crop = {}
    for r in preds:
        preds_by_crop.setdefault(r['crop_path'], {})[r['engine']] = r
    return tracks, preds, gt, preds_by_crop, report


# ---------------------------------------------------------------------------
# Figuras
# ---------------------------------------------------------------------------

def fig_accuracy_cer(report, out_path):
    engines = ENGINE_ORDER
    acc = [report['engines'][e]['exact_accuracy'] for e in engines]
    cer = [report['engines'][e]['mean_cer'] for e in engines]
    x = np.arange(len(engines))
    width = 0.38

    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    b1 = ax.bar(x - width / 2, acc, width, label='Accuracy exacto',
                color='#2ca02c', edgecolor='black', linewidth=0.6)
    b2 = ax.bar(x + width / 2, cer, width, label='CER (Character Error Rate)',
                color='#d62728', edgecolor='black', linewidth=0.6)

    for bars in (b1, b2):
        for b in bars:
            h = b.get_height()
            ax.text(b.get_x() + b.get_width() / 2, h + 0.015, f'{h:.3f}',
                    ha='center', va='bottom', fontsize=9)

    ax.set_xticks(x)
    ax.set_xticklabels([ENGINE_LABELS[e] for e in engines])
    ax.set_ylabel('Valor')
    ax.set_ylim(0, 1.05)
    ax.set_title('Accuracy exacto y CER por motor de OCR')
    ax.legend(loc='upper right')
    ax.grid(axis='y', alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


def fig_latency(report, out_path):
    engines = ENGINE_ORDER
    lat = [report['engines'][e]['mean_latency_ms'] for e in engines]
    colors = [ENGINE_COLORS[e] for e in engines]

    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    bars = ax.bar([ENGINE_LABELS[e] for e in engines], lat,
                  color=colors, edgecolor='black', linewidth=0.6)
    for b, v in zip(bars, lat):
        ax.text(b.get_x() + b.get_width() / 2, v * 1.05, f'{v:.1f} ms',
                ha='center', va='bottom', fontsize=10)
    ax.set_yscale('log')
    ax.set_ylabel('Latencia por imagen (ms, escala log)')
    ax.set_title('Latencia promedio de inferencia por motor')
    ax.grid(axis='y', alpha=0.3, which='both')
    ax.set_ylim(10, max(lat) * 3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


def fig_area_distribution(tracks, out_path):
    areas = [int(r['area']) for r in tracks]
    fig, ax = plt.subplots(figsize=(7.5, 4.0))
    ax.hist(areas, bins=12, color='#1f77b4', edgecolor='black', linewidth=0.6)
    ax.set_xlabel('Área del bbox (px²)')
    ax.set_ylabel('Número de placas (track ID únicos)')
    ax.set_title(
        f'Distribución de tamaño de los crops extraídos ({len(areas)} placas)'
    )
    ax.axvline(np.median(areas), linestyle='--', color='black',
               label=f'Mediana = {int(np.median(areas))} px²')
    ax.legend()
    ax.grid(axis='y', alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


def fig_qualitative_grid(preds_by_crop, gt, out_path):
    """Grid 3x2 con 6 crops representativos.

    Casos elegidos para mostrar comportamientos típicos:
      - track_0004 (LEK995): placa grande, todos los motores avanzados aciertan
      - track_0017 (PEM414): mayor confianza EasyOCR
      - track_0033 (PFI825): Gemma rescata donde EasyOCR solo ve dígitos
      - track_0006 (MUU996): Gemma rescata donde EasyOCR produce basura
      - track_0034 (JRX604): EasyOCR confunde J↔U (URX604)
      - track_0037 (PEZ854): EasyOCR predice PEZ051 (error en dígitos)
    """
    cases = [
        ('plate-ocr/data/trusted/crops/track_0004.png', 'LEK995'),
        ('plate-ocr/data/trusted/crops/track_0017.png', 'PEM414'),
        ('plate-ocr/data/trusted/crops/track_0033.png', 'PFI825'),
        ('plate-ocr/data/trusted/crops/track_0006.png', 'MUU996'),
        ('plate-ocr/data/trusted/crops/track_0034.png', 'JRX604'),
        ('plate-ocr/data/trusted/crops/track_0037.png', 'PEZ854'),
    ]

    fig, axes = plt.subplots(3, 2, figsize=(11, 10.5))
    for ax, (crop_path, expected_gt) in zip(axes.flat, cases):
        img_path = ROOT / crop_path
        img = Image.open(img_path)
        ax.imshow(img)
        ax.axis('off')

        truth = gt.get(crop_path, '?')
        engines_preds = preds_by_crop.get(crop_path, {})

        lines = [f"GT: {truth or '(vacío)'}"]
        for eng in ENGINE_ORDER:
            row = engines_preds.get(eng, {})
            norm = row.get('normalized') or ''
            raw = row.get('raw_text') or ''
            if norm:
                shown = norm
            elif raw:
                shown = f"<{raw}>"
            else:
                shown = '—'
            marker = '✓' if (norm and norm == truth) else ('✗' if norm else '·')
            color = 'green' if marker == '✓' else ('red' if marker == '✗' else 'gray')
            lines.append((eng, ENGINE_LABELS[eng], shown, marker, color))

        # GT title
        ax.set_title(f"track_{img_path.stem.split('_')[1]}  —  GT: {truth or '(vacío)'}",
                     fontsize=10)

        # Predicciones como text box debajo de la imagen
        y0 = -0.05
        for i, (eng, label, shown, marker, color) in enumerate(lines[1:]):
            ax.text(0.0, y0 - 0.10 * i,
                    f"{marker} {label}: {shown}",
                    transform=ax.transAxes,
                    fontsize=9,
                    color=color,
                    family='monospace',
                    verticalalignment='top')

    fig.suptitle('Ejemplos cualitativos: predicciones de los cuatro motores',
                 fontsize=12)
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    fig.savefig(out_path, dpi=150, bbox_inches='tight')
    plt.close(fig)


# ---------------------------------------------------------------------------
# Tablas
# ---------------------------------------------------------------------------

def tabla_pipeline(tracks, preds, gt, out_path):
    with_plate = sum(1 for v in gt.values() if v)
    without = sum(1 for v in gt.values() if not v)
    areas = [int(r['area']) for r in tracks]
    confs = [float(r['conf']) for r in tracks]
    tex = r"""\begin{table}[H]
\centering
\caption{Estadísticas del pipeline de extracción de placas a partir del video \texttt{carros.mp4}: detección con YOLOv8m, seguimiento con ByteTrack y selección del mejor crop por track ID.}
\label{tab:pipeline_extraccion}
\begin{tabular}{ll}
\hline
\textbf{Etapa} & \textbf{Valor} \\
\hline
Video de entrada & \texttt{carros.mp4} (1280 $\times$ 720) \\
Frames procesados & """ + f"{2059}" + r""" \\
Detector & YOLOv8m fine-tuned (\texttt{best.pt}) \\
Umbral de confianza & 0.5 \\
Seguidor de objetos & ByteTrack (\texttt{bytetrack.yaml}) \\
Placas únicas detectadas (track IDs) & """ + f"{len(tracks)}" + r""" \\
Criterio del mejor crop & $\text{score} = \text{conf} \times \sqrt{\text{área}}$ \\
Padding aplicado al bbox & 5\% \\
Mediana de área del crop (px$^2$) & """ + f"{int(np.median(areas))}" + r""" \\
Mediana de confianza & """ + f"{np.median(confs):.3f}" + r""" \\
Placas legibles (ground truth no vacío) & """ + f"{with_plate}" + r""" \\
Crops sin placa legible (ground truth vacío) & """ + f"{without}" + r""" \\
\hline
\end{tabular}
\end{table}
"""
    out_path.write_text(tex, encoding='utf-8')


def tabla_comparativa_ocr(report, out_path):
    rows = []
    for engine in ENGINE_ORDER:
        m = report['engines'][engine]
        empty = (f"{m['empty_recall']:.2f}" if m['empty_recall'] is not None else '---')
        rows.append(
            f"{ENGINE_LABELS[engine]} & {m['n']} & {m['exact_accuracy']:.3f} "
            f"& {m['mean_cer']:.3f} & {m['mean_latency_ms']:.1f} & {empty} \\\\"
        )
    tex = r"""\begin{table}[H]
\centering
\caption{Comparación cuantitativa de los tres motores de OCR evaluados sobre los """ + str(report['n_reviewed']) + r""" crops generados por el pipeline de detección, con \textit{ground truth} etiquetado manualmente.}
\label{tab:ocr_comparativa}
\begin{tabular}{lccccc}
\hline
\textbf{Motor} & \textbf{N} & \textbf{Accuracy} & \textbf{CER} & \textbf{Latencia (ms)} & \textbf{Recall vacíos} \\
\hline
""" + '\n'.join(rows) + r"""
\hline
\end{tabular}
\end{table}
"""
    out_path.write_text(tex, encoding='utf-8')


def _val(p, eng, kind='normalized'):
    row = p.get(eng, {})
    if kind == 'normalized':
        return row.get('normalized') or '---'
    return row.get('raw_text') or '---'


def tabla_predicciones_detalladas(preds_by_crop, gt, out_path, max_rows=12):
    """Subset de placas con GT no vacío + 3 predicciones por motor."""
    rows_with_gt = [(cp, g) for cp, g in gt.items() if g]
    rows_with_gt.sort(key=lambda x: x[0])
    rows_with_gt = rows_with_gt[:max_rows]

    body_rows = []
    for crop_path, truth in rows_with_gt:
        tid = crop_path.split('track_')[1].split('.')[0]
        p = preds_by_crop.get(crop_path, {})
        t = _val(p, 'tesseract')
        e = _val(p, 'easyocr')
        g = _val(p, 'gemma')
        o = _val(p, 'olmocr')

        def mark(v):
            return f"\\textbf{{{v}}}" if v == truth else v

        body_rows.append(
            f"{tid} & {truth} & {mark(t)} & {mark(e)} & {mark(g)} & {mark(o)} \\\\"
        )

    tex = r"""\begin{table}[H]
\centering
\caption{Muestra de predicciones detalladas para las primeras """ + str(len(rows_with_gt)) + r""" placas con \textit{ground truth} no vacío. En \textbf{negrita} las predicciones que coinciden exactamente con el \textit{ground truth} (formato normalizado XXX\#\#\#).}
\label{tab:predicciones_detalladas}
\begin{tabular}{cccccc}
\hline
\textbf{Track} & \textbf{GT} & \textbf{Tesseract} & \textbf{EasyOCR} & \textbf{Gemma 4} & \textbf{OLMoCR} \\
\hline
""" + '\n'.join(body_rows) + r"""
\hline
\end{tabular}
\end{table}
"""
    out_path.write_text(tex, encoding='utf-8')


# ---------------------------------------------------------------------------
# Texto del análisis
# ---------------------------------------------------------------------------

def write_analysis_md(report, tracks, gt, out_path):
    n = report['n_reviewed']
    with_p = sum(1 for v in gt.values() if v)
    md = f"""# Análisis de resultados — Objetivo 1 (OCR)

> Cadena completa de procesamiento: video → detección → seguimiento → OCR comparativo → revisión manual.

## Pipeline

1. **Video de entrada**: `carros.mp4` (1280×720, 2 059 frames).
2. **Detección**: modelo YOLOv8m fine-tuned (`runs/plate_train/weights/best.pt`) con umbral de confianza 0.5.
3. **Seguimiento**: ByteTrack (integrado en ultralytics) con `persist=True` para mantener IDs entre frames.
4. **Selección del mejor crop**: para cada track ID se conserva un único frame, el que maximiza `score = confianza × √(área)`, con padding del 5 %.
5. **OCR comparativo**: cuatro motores ejecutados sobre cada crop — Tesseract con preprocesamiento (grayscale + autocontrast + upscale a 100 px de altura), EasyOCR (modelo inglés en GPU), Gemma 4 E2B y OLMoCR 2 7B (ambos servidos localmente por LM Studio vía API compatible con OpenAI).
6. **Revisión manual**: GUI tkinter para etiquetar la placa real de cada crop (formato colombiano `XXX###`, o vacío si no es legible).
7. **Evaluación**: accuracy exacto, CER (Character Error Rate, distancia de Levenshtein normalizada), recall de vacíos y latencia promedio por motor.

## Resultados

De los {len(tracks)} crops generados por el detector, **{with_p}** contienen una placa legible y **{n - with_p}** son crops difíciles (placa pixelada, ángulo extremo, oclusión).

| Motor | N | Accuracy exacto | CER | Latencia (ms) | Recall de vacíos |
|---|---|---|---|---|---|
"""
    for eng in ENGINE_ORDER:
        m = report['engines'][eng]
        empty = (f"{m['empty_recall']:.2f}" if m['empty_recall'] is not None else '—')
        md += f"| {ENGINE_LABELS[eng]} | {m['n']} | {m['exact_accuracy']:.3f} | {m['mean_cer']:.3f} | {m['mean_latency_ms']:.1f} | {empty} |\n"

    gemma_acc = report['engines']['gemma']['exact_accuracy']
    easy_acc = report['engines']['easyocr']['exact_accuracy']
    tess_acc = report['engines']['tesseract']['exact_accuracy']
    olmocr_acc = report['engines']['olmocr']['exact_accuracy']
    gemma_lat = report['engines']['gemma']['mean_latency_ms']
    easy_lat = report['engines']['easyocr']['mean_latency_ms']
    olmocr_lat = report['engines']['olmocr']['mean_latency_ms']
    gemma_cer = report['engines']['gemma']['mean_cer']
    olmocr_cer = report['engines']['olmocr']['mean_cer']

    md += f"""
## Hallazgos

1. **Gemma 4 E2B obtiene la mayor accuracy exacto** ({gemma_acc:.1%}) gracias a un proceso interno de razonamiento (~270 tokens) que filtra respuestas inválidas antes de emitirlas — solo entrega placas que cumplen el formato `XXX###` o cadena vacía.
2. **OLMoCR 2 7B obtiene el menor CER** ({olmocr_cer:.3f} vs {gemma_cer:.3f} de Gemma) con accuracy {olmocr_acc:.1%}. Al ser un modelo especializado en OCR, sus errores ocurren típicamente en un solo carácter (confusiones tipo Q↔O, I↔1) en lugar de fallos completos. Su latencia ({olmocr_lat:.0f} ms) es ~{gemma_lat / olmocr_lat:.1f}× menor que la de Gemma porque no realiza fase de razonamiento extensa.
3. **EasyOCR es el motor más rápido** ({easy_lat:.0f} ms vs {gemma_lat:.0f} ms de Gemma, un factor de {gemma_lat / easy_lat:.0f}× a favor de EasyOCR). Es la única alternativa viable para procesamiento en tiempo real sobre flujos de cámara a alta tasa de muestreo.
4. **Tesseract no es competitivo** ({tess_acc:.1%} de accuracy) aún con preprocesamiento (grayscale, autocontrast, upscale). Los crops obtenidos del video son mucho más pequeños y ruidosos que los documentos para los que la librería fue diseñada.
5. **Recall de vacíos perfecto en los cuatro motores** tras aplicar la normalización al formato colombiano y un cap de longitud (≤ 15 caracteres alfanuméricos crudos) para descartar alucinaciones del modelo (e.g. eco del prompt).
6. **Patrón de errores diferenciado**: EasyOCR comete errores estructurales (omite letras, `PEZ051` vs `PEZ854`); Gemma falla silenciosamente devolviendo vacío; OLMoCR produce variaciones de un carácter (`GXM795` vs `GXN795`, `HIN737` vs `HTN727`), lo que se refleja en su CER bajo.

## Limitaciones

- El conjunto de evaluación es pequeño ({n} placas únicas) porque proviene de un solo video de demostración. Una evaluación más robusta requeriría docenas de videos con condiciones variables (clima, hora del día, ángulos de cámara).
- Gemma 4 E2B sirve la respuesta vía LM Studio con un tiempo de razonamiento variable; la latencia podría reducirse usando un modelo sin thinking o ajustando `reasoning_effort`.
- OLMoCR tiende a alucinar texto cuando el crop no contiene placa legible, repitiendo parte del prompt. El cap de longitud en el normalizador mitiga este efecto pero un modelo OCR-puro mejor instruido podría ser preferible.
- El modelo de detección está entrenado con un dataset internacional (Roboflow `license-plate-recognition-rxg4e`), por lo que las predicciones de OCR podrían mejorar con fine-tuning sobre placas colombianas específicamente.

## Recomendación de uso

| Escenario | Motor recomendado |
|---|---|
| Procesamiento en tiempo real (>10 FPS) | EasyOCR |
| Máxima accuracy exacto, sin restricción de latencia | Gemma 4 E2B (offline) |
| Mejor balance accuracy/latencia para procesamiento por lotes | OLMoCR 2 7B |
| Pipeline híbrido | EasyOCR en primera pasada, OLMoCR o Gemma como segunda opinión cuando la confianza de EasyOCR es baja |

## Archivos

- `figures/comparativa_accuracy_cer.png` — barras de accuracy y CER.
- `figures/comparativa_latencia.png` — barras de latencia en escala log.
- `figures/ejemplos_cualitativos.png` — grid 3×2 con seis crops representativos.
- `figures/distribucion_areas_crops.png` — histograma de tamaños del bounding box.
- `tables/tabla_pipeline_extraccion.tex` — estadísticas del pipeline.
- `tables/tabla_ocr_comparativa.tex` — métricas globales por motor.
- `tables/tabla_predicciones_detalladas.tex` — muestra de predicciones crudas.
- `data/ocr_metrics.json` — reporte consolidado.
- `objetivo_1_ocr_secciones.tex` — texto LaTeX listo para `\\input{{output2/objetivo_1_ocr_secciones.tex}}`.
"""
    out_path.write_text(md, encoding='utf-8')


def write_analysis_tex(report, gt, tracks, out_path):
    n = report['n_reviewed']
    n_tracks = len(tracks)
    with_p = sum(1 for v in gt.values() if v)
    gemma_acc = report['engines']['gemma']['exact_accuracy']
    easy_acc = report['engines']['easyocr']['exact_accuracy']
    tess_acc = report['engines']['tesseract']['exact_accuracy']
    olmocr_acc = report['engines']['olmocr']['exact_accuracy']
    gemma_lat = report['engines']['gemma']['mean_latency_ms']
    easy_lat = report['engines']['easyocr']['mean_latency_ms']
    olmocr_lat = report['engines']['olmocr']['mean_latency_ms']
    gemma_cer = report['engines']['gemma']['mean_cer']
    olmocr_cer = report['engines']['olmocr']['mean_cer']

    tex = r"""% =============================================================================
%  Análisis de resultados — Objetivo 1, parte OCR (extracción + reconocimiento)
%
%  Para incluir en `tesis_Diego.tex` mediante:
%      \input{output2/objetivo_1_ocr_secciones.tex}
%
%  Las tablas y figuras se cargan desde:
%      output2/tables/*.tex   (vía \input)
%      output2/figures/*.png  (vía \includegraphics)
%
%  Dependencias del preámbulo: graphicx, float, booktabs (opcional).
% =============================================================================

\subsection{Pipeline de extracción y reconocimiento}

Sobre el modelo de detección presentado en la sección anterior se construyó
un pipeline completo de procesamiento por video que cubre los tres pasos
de la cadena del Objetivo~1: detección, seguimiento y OCR. La entrada es un
fragmento de video tomado en una vía urbana de Pereira y la salida es la
secuencia de placas reconocidas con su correspondiente puntaje de
confianza, evaluada contra etiquetas manuales.

El pipeline se ejecuta en cuatro etapas independientes que comparten un
formato de almacenamiento sobre disco (\texttt{trusted}, \texttt{refined})
para garantizar idempotencia y trazabilidad:

\begin{enumerate}
    \item \textbf{Detección con seguimiento}: el modelo YOLOv8m
    fine-tuned se invoca con el método \texttt{model.track()} de Ultralytics,
    que integra \textit{ByteTrack} sobre las cajas detectadas para asignar
    un identificador estable a cada placa entre frames consecutivos.
    \item \textbf{Selección del mejor crop}: para cada \textit{track ID} se
    conserva un único frame, el que maximiza el puntaje compuesto
    $\text{score} = \text{conf} \times \sqrt{\text{área}}$, lo cual favorece
    detecciones grandes y de alta confianza. Al recorte se le aplica un
    padding del 5\,\% para compensar imprecisiones en los bordes del
    \textit{bounding box}.
    \item \textbf{OCR comparativo}: cuatro motores procesan en paralelo
    cada crop --- Tesseract con preprocesamiento (escala de grises,
    \textit{autocontrast} y \textit{upscale} a 100\,px de altura), EasyOCR
    (modelo inglés con aceleración GPU), Gemma~4~E2B (modelo multimodal
    de 2\,B parámetros con razonamiento interno) y OLMoCR~2~7B (modelo
    de Allen~AI especializado en OCR, de 7\,B parámetros). Los dos
    modelos basados en LLM se sirven localmente con LM~Studio mediante
    una API compatible con OpenAI. Cada predicción se normaliza
    posicionalmente al formato colombiano de seis caracteres
    \texttt{XXX\#\#\#}.
    \item \textbf{Revisión manual y evaluación}: una interfaz gráfica
    desarrollada en Tkinter presenta cada crop con las cuatro predicciones
    y solicita al evaluador la placa correcta. Las anotaciones se cruzan
    con las predicciones para calcular las métricas finales.
\end{enumerate}

La tabla~\ref{tab:pipeline_extraccion} resume las estadísticas globales
del pipeline ejecutado sobre el video \texttt{carros.mp4}.

\input{output2/tables/tabla_pipeline_extraccion.tex}

La figura~\ref{fig:dist_areas} muestra la distribución del tamaño de los
crops extraídos. La gran dispersión refleja la variedad de distancias
entre los vehículos y la cámara: las placas más cercanas superan los
14\,000\,px$^2$ mientras que las más lejanas apenas alcanzan 900\,px$^2$,
lo que constituye un reto significativo para los motores de OCR.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.75\textwidth]{output2/figures/distribucion_areas_crops.png}
    \caption{Distribución del área del \textit{bounding box} para los crops
    extraídos del video. La gran cola hacia los valores pequeños evidencia
    la presencia de placas distantes en la escena.}
    \label{fig:dist_areas}
\end{figure}

\subsection{Resultados comparativos de OCR}

El detector entregó """ + f"{n_tracks}" + r""" recortes \textbf{únicos} de placas a partir del
video, de los cuales """ + f"{with_p}" + r""" resultaron legibles tras la inspección manual y
""" + f"{n - with_p}" + r""" fueron clasificados como no legibles. Los cuatro motores se
evaluaron sobre los """ + f"{n}" + r""" crops y los resultados consolidados se presentan en
la tabla~\ref{tab:ocr_comparativa}.

\input{output2/tables/tabla_ocr_comparativa.tex}

La figura~\ref{fig:acc_cer} compara visualmente el \textit{accuracy} exacto
(coincidencia carácter a carácter con el \textit{ground truth}) y el
\textit{Character Error Rate} (CER) por motor.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.8\textwidth]{output2/figures/comparativa_accuracy_cer.png}
    \caption{Comparación de \textit{accuracy} exacto y CER por motor de
    OCR. Gemma~4 lidera en \textit{accuracy} mientras que OLMoCR~2 obtiene
    el menor CER; Tesseract no logra normalizar ninguna predicción al
    formato colombiano.}
    \label{fig:acc_cer}
\end{figure}

La figura~\ref{fig:latencia} muestra la latencia promedio en escala
logarítmica, ya que la diferencia entre EasyOCR y Gemma supera dos
órdenes de magnitud.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.75\textwidth]{output2/figures/comparativa_latencia.png}
    \caption{Latencia promedio por crop. La escala vertical es logarítmica.
    EasyOCR procesa cada placa en """ + f"{easy_lat:.0f}" + r"""~ms,
    OLMoCR en """ + f"{olmocr_lat:.0f}" + r"""~ms y Gemma~4 requiere
    """ + f"{gemma_lat:.0f}" + r"""~ms por su proceso interno de
    razonamiento.}
    \label{fig:latencia}
\end{figure}

La tabla~\ref{tab:predicciones_detalladas} ilustra el comportamiento de
los cuatro motores sobre una muestra de placas legibles, con las
predicciones que coinciden exactamente resaltadas en negrita.

\input{output2/tables/tabla_predicciones_detalladas.tex}

Finalmente, la figura~\ref{fig:ejemplos_cualitativos} reúne seis crops
representativos para visualizar los patrones de error de cada motor.

\begin{figure}[H]
    \centering
    \includegraphics[width=0.95\textwidth]{output2/figures/ejemplos_cualitativos.png}
    \caption{Ejemplos cualitativos de predicciones de los cuatro motores.
    Las marcas \texttt{✓} y \texttt{✗} indican coincidencia o discrepancia
    con el \textit{ground truth} tras la normalización al formato
    colombiano.}
    \label{fig:ejemplos_cualitativos}
\end{figure}

\subsection{Análisis y discusión}

El análisis cuantitativo y cualitativo de los cuatro motores arroja varias
conclusiones útiles para el diseño del sistema final:

\begin{itemize}
    \item \textbf{Gemma~4~E2B alcanza la mayor accuracy exacto}
    (""" + f"{gemma_acc * 100:.1f}" + r"""\,\%), superior en
    """ + f"{(gemma_acc - easy_acc) * 100:.1f}" + r"""~puntos porcentuales
    a EasyOCR. Su ventaja se origina en un proceso interno de razonamiento
    (\textit{thinking}) que precede a la respuesta y consume del orden de
    270~tokens; este consumo explica también su latencia significativamente
    mayor.
    \item \textbf{OLMoCR~2~7B obtiene el menor CER} entre los cuatro
    motores (""" + f"{olmocr_cer:.3f}" + r""" frente a
    """ + f"{gemma_cer:.3f}" + r""" de Gemma), con una \textit{accuracy}
    exacto de """ + f"{olmocr_acc * 100:.1f}" + r"""\,\%. Al ser un modelo
    especializado en OCR, sus errores son típicamente de un solo
    carácter (confusiones \texttt{Q$\leftrightarrow$O},
    \texttt{N$\leftrightarrow$M}) y rara vez completos. Su latencia
    (""" + f"{olmocr_lat:.0f}" + r"""~ms) es aproximadamente
    """ + f"{gemma_lat / olmocr_lat:.1f}" + r"""$\times$ menor que la de
    Gemma porque no ejecuta una fase de razonamiento extensa.
    \item \textbf{EasyOCR es el motor más rápido} por un factor de
    """ + f"{gemma_lat / easy_lat:.0f}" + r"""$\times$ frente a Gemma y
    """ + f"{olmocr_lat / easy_lat:.0f}" + r"""$\times$ frente a OLMoCR.
    A """ + f"{easy_lat:.0f}" + r"""~ms por crop puede sostener
    cómodamente las tasas de muestreo típicas de cámaras urbanas
    (1--5\,FPS por carril) con margen para el resto del pipeline,
    lo que lo convierte en la opción natural para procesamiento en
    tiempo real.
    \item \textbf{Tesseract no es competitivo} en este escenario
    (""" + f"{tess_acc * 100:.1f}" + r"""\,\% de \textit{accuracy}) aun
    aplicando preprocesamiento. Las placas extraídas son mucho más
    pequeñas que el rango de tamaños para el cual la librería fue
    calibrada, y la decoración de fondo (números de departamento, escudos)
    introduce ruido adicional. Su utilidad práctica en este pipeline es
    marginal.
    \item \textbf{Recall de vacíos perfecto} en los cuatro motores tras
    aplicar la normalización posicional al formato \texttt{XXX\#\#\#} con
    un tope de longitud (15 caracteres alfanuméricos) que filtra las
    alucinaciones del modelo --- como el caso de OLMoCR repitiendo parte
    del \textit{prompt} cuando no encuentra texto en el crop.
    \item \textbf{Patrón de errores diferenciado}: EasyOCR omite caracteres
    o los confunde estructuralmente (\texttt{J$\rightarrow$U},
    \texttt{PEZ051 vs PEZ854}); Gemma prefiere fallar a producir una
    placa incorrecta (devuelve vacío); OLMoCR genera variaciones de
    un carácter (\texttt{GXM795 vs GXN795},
    \texttt{HIN737 vs HTN727}), patrón coherente con su CER bajo.
\end{itemize}

A partir de estos resultados se propone un esquema híbrido para
producción: EasyOCR como motor por defecto en línea con la cámara y
OLMoCR como segunda opinión asíncrona sobre los crops donde la confianza
de EasyOCR no supera un umbral configurable, gracias a su combinación
favorable de \textit{accuracy} y latencia. Gemma puede emplearse en
escenarios offline donde se busca la máxima precisión a expensas del
tiempo; Tesseract queda descartado para este caso de uso.

Como trabajo futuro se sugiere ampliar el conjunto de evaluación a
varios videos con condiciones diversas (clima, hora, ángulos de cámara),
realizar \textit{fine-tuning} del detector con imágenes locales de
placas colombianas para reducir el sesgo del dataset internacional, y
explorar el uso de OLMoCR con un \textit{prompt} más restrictivo para
eliminar el comportamiento de eco observado.
"""
    out_path.write_text(tex, encoding='utf-8')


def write_readme(report, out_path):
    md = f"""# output2/ — Análisis del Objetivo 1 (parte OCR)

Carpeta generada automáticamente por `plate-ocr/build_ocr_output.py`.

Complementa `output/` (parte de detección) con los resultados de la cadena
**extracción → seguimiento → OCR comparativo → revisión manual**.

## Contenido

- `objetivo_1_ocr_analisis.md` — análisis completo en español (lectura humana).
- `objetivo_1_ocr_secciones.tex` — texto LaTeX para `\\input{{output2/objetivo_1_ocr_secciones.tex}}` en `tesis_Diego.tex`.
- `figures/` — 4 figuras PNG referenciadas desde el `.tex`.
- `tables/` — 3 tablas LaTeX (`\\input` desde el `.tex`).
- `data/ocr_metrics.json` — reporte consolidado.

## Resultados clave

- Pipeline: video (2 059 frames) → 27 placas únicas tras ByteTrack.
- Mejor motor por accuracy: **Gemma 4 E2B** ({report['engines']['gemma']['exact_accuracy']:.1%}).
- Más rápido: **EasyOCR** ({report['engines']['easyocr']['mean_latency_ms']:.0f} ms/crop).
- Tesseract no es competitivo en este escenario ({report['engines']['tesseract']['exact_accuracy']:.1%}).

## Cómo regenerar

```powershell
.\\venv\\Scripts\\python plate-ocr\\build_ocr_output.py
```

Idempotente: cada ejecución sobreescribe los archivos.
"""
    out_path.write_text(md, encoding='utf-8')


def write_data_json(report, tracks, gt, out_path):
    payload = {
        'n_reviewed': report['n_reviewed'],
        'n_tracks': len(tracks),
        'n_with_plate': sum(1 for v in gt.values() if v),
        'n_without_plate': sum(1 for v in gt.values() if not v),
        'frames_processed': 2059,
        'median_area_px2': int(np.median([int(r['area']) for r in tracks])),
        'engines': report['engines'],
    }
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    # Crear estructura
    for d in (OUTPUT, FIG_DIR, TBL_DIR, DATA_DIR):
        d.mkdir(parents=True, exist_ok=True)

    tracks, preds, gt, preds_by_crop, report = load_data()

    print("Generando figuras…")
    fig_accuracy_cer(report, FIG_DIR / 'comparativa_accuracy_cer.png')
    fig_latency(report, FIG_DIR / 'comparativa_latencia.png')
    fig_area_distribution(tracks, FIG_DIR / 'distribucion_areas_crops.png')
    fig_qualitative_grid(preds_by_crop, gt, FIG_DIR / 'ejemplos_cualitativos.png')

    print("Generando tablas LaTeX…")
    tabla_pipeline(tracks, preds, gt, TBL_DIR / 'tabla_pipeline_extraccion.tex')
    tabla_comparativa_ocr(report, TBL_DIR / 'tabla_ocr_comparativa.tex')
    tabla_predicciones_detalladas(preds_by_crop, gt, TBL_DIR / 'tabla_predicciones_detalladas.tex')

    print("Generando textos…")
    write_data_json(report, tracks, gt, DATA_DIR / 'ocr_metrics.json')
    write_analysis_md(report, tracks, gt, OUTPUT / 'objetivo_1_ocr_analisis.md')
    write_analysis_tex(report, gt, tracks, OUTPUT / 'objetivo_1_ocr_secciones.tex')
    write_readme(report, OUTPUT / 'README.md')

    print()
    print(f"OK. Output en: {OUTPUT}")
    print(f"  Mejor accuracy:   Gemma 4 E2B ({report['engines']['gemma']['exact_accuracy']:.1%})")
    print(f"  Menor CER:        OLMoCR 2 7B ({report['engines']['olmocr']['mean_cer']:.3f})")
    print(f"  Más rápido:       EasyOCR ({report['engines']['easyocr']['mean_latency_ms']:.1f} ms)")
    print(f"  Placas únicas:    {len(tracks)}")


if __name__ == '__main__':
    main()
