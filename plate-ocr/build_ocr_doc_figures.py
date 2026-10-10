"""Genera figuras diagramáticas para ocr_doc/ (sección EXPERIMENTOS de la tesis).

Por ahora produce un único diagrama de bloques del pipeline experimental.
Es idempotente: cada ejecución sobreescribe la salida.
"""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
from matplotlib.lines import Line2D

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / 'ocr_doc' / 'figures' / 'pipeline_experimento.png'


def box(ax, x, y, w, h, text, color='#cfe2f3', edge='#1f4e79', fontsize=9):
    p = FancyBboxPatch((x, y), w, h, boxstyle='round,pad=0.02',
                       linewidth=1.2, facecolor=color, edgecolor=edge)
    ax.add_patch(p)
    ax.text(x + w / 2, y + h / 2, text, ha='center', va='center',
            fontsize=fontsize, color='#0b1e3a', wrap=True)


def arrow(ax, x1, y1, x2, y2, label=''):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2),
                                 arrowstyle='->,head_width=4,head_length=6',
                                 linewidth=1.0, color='#444'))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.4, label,
                ha='center', va='bottom', fontsize=7.5,
                color='#444', style='italic')


def main():
    OUT.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(11, 7))
    ax.set_xlim(0, 22)
    ax.set_ylim(0, 14)
    ax.axis('off')

    # Entrada
    box(ax, 0.5, 11, 4, 1.6,
        'Video de entrada\ncarros.mp4 (1280×720, 2 059 frames)',
        color='#fff2cc', edge='#bf9000')

    # Detección
    box(ax, 6, 11, 4, 1.6,
        'Detección + tracking\nYOLOv8m  +  ByteTrack',
        color='#cfe2f3')

    # Selección
    box(ax, 11.5, 11, 4, 1.6,
        'Selección del mejor crop\nscore = conf × √área',
        color='#cfe2f3')

    # Trusted
    box(ax, 17, 11, 4.5, 1.6,
        'data/trusted/\n27 crops PNG + tracks.csv',
        color='#d9ead3', edge='#38761d')

    # Cuatro motores OCR
    eng_y = 7
    box(ax, 1, eng_y, 4.5, 1.5,
        'Tesseract\n(grayscale + autocontrast + upscale)',
        color='#f4cccc', edge='#990000')
    box(ax, 6.5, eng_y, 4.5, 1.5,
        'EasyOCR\n(modelo inglés, GPU)',
        color='#cfe2f3')
    box(ax, 12, eng_y, 4.5, 1.5,
        'Gemma 4 E2B\n(LM Studio, multimodal)',
        color='#d9ead3', edge='#38761d')
    box(ax, 17, eng_y, 4.5, 1.5,
        'OLMoCR 2 7B\n(LM Studio, especializado)',
        color='#fce5cd', edge='#b45f06')

    # Refined
    box(ax, 0.5, 4, 7, 1.5,
        'data/refined/predictions.csv\n4 engines × 27 crops = 108 filas',
        color='#d9ead3', edge='#38761d')

    # GUI tkinter
    box(ax, 8.5, 4, 6, 1.5,
        'Revisión manual (GUI tkinter)\nentrada del ground truth XXX###',
        color='#ead1dc', edge='#741b47')

    # Reviewed
    box(ax, 15.5, 4, 6, 1.5,
        'data/refined/reviewed.csv\n27 ground truths',
        color='#d9ead3', edge='#38761d')

    # Evaluación
    box(ax, 5.5, 0.8, 11, 1.6,
        'evaluate_ocr.py — métricas por motor\n'
        'Accuracy exacto · CER (Levenshtein) · Latencia · Recall vacíos',
        color='#fff2cc', edge='#bf9000', fontsize=10)

    # Flechas
    arrow(ax, 4.5, 11.8, 6, 11.8)
    arrow(ax, 10, 11.8, 11.5, 11.8)
    arrow(ax, 15.5, 11.8, 17, 11.8)

    # De trusted a cada motor
    for ex in (3.25, 8.75, 14.25, 19.25):
        arrow(ax, 19.25, 11, ex, 8.5)

    # De los motores a predictions.csv
    for ex in (3.25, 8.75, 14.25, 19.25):
        arrow(ax, ex, 7, 4, 5.5)

    # De trusted a GUI
    arrow(ax, 19.25, 11, 11.5, 5.5)

    # De GUI a reviewed
    arrow(ax, 14.5, 4.75, 15.5, 4.75)

    # De predictions y reviewed a evaluate
    arrow(ax, 4, 4, 8, 2.4)
    arrow(ax, 18.5, 4, 14, 2.4)

    # Título
    fig.suptitle('Diseño experimental para comparación de motores de OCR de placas',
                 fontsize=12, y=0.97)

    # Leyenda de colores
    legend_items = [
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#fff2cc',
               markeredgecolor='#bf9000', markersize=11, label='Entradas / salidas finales'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#cfe2f3',
               markeredgecolor='#1f4e79', markersize=11, label='Procesamiento automático'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#d9ead3',
               markeredgecolor='#38761d', markersize=11, label='Artefactos persistidos'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#ead1dc',
               markeredgecolor='#741b47', markersize=11, label='Intervención humana'),
    ]
    ax.legend(handles=legend_items, loc='lower right',
              bbox_to_anchor=(1.0, -0.05), fontsize=8, frameon=False, ncol=4)

    fig.tight_layout(rect=[0, 0.02, 1, 0.95])
    fig.savefig(OUT, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"OK: {OUT}")


if __name__ == '__main__':
    main()
