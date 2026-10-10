"""Genera el diagrama del pipeline de entrenamiento para deteccion_doc/.

Idempotente: cada ejecución sobreescribe la salida.
"""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
from matplotlib.lines import Line2D

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / 'deteccion_doc' / 'figures' / 'pipeline_experimento_deteccion.png'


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
    fig, ax = plt.subplots(figsize=(11, 7.5))
    ax.set_xlim(0, 22)
    ax.set_ylim(0, 15)
    ax.axis('off')

    # ── Fila 1: Dataset ──────────────────────────────────────────────
    box(ax, 0.5, 12, 5, 1.6,
        'Dataset Roboflow\nlicense-plate-recognition-rxg4e v4\n(formato YOLO, 1 clase)',
        color='#fff2cc', edge='#bf9000')

    box(ax, 7, 13, 4.5, 0.9,
        'train  · 21 173 imágenes',
        color='#d9ead3', edge='#38761d', fontsize=8.5)
    box(ax, 7, 11.7, 4.5, 0.9,
        'valid  · 2 046 imágenes',
        color='#d9ead3', edge='#38761d', fontsize=8.5)
    box(ax, 7, 10.4, 4.5, 0.9,
        'test   · 1 019 imágenes',
        color='#d9ead3', edge='#38761d', fontsize=8.5)

    # ── Modelo base ─────────────────────────────────────────────────
    box(ax, 13.5, 12, 4.5, 1.6,
        'YOLOv8m\npesos preentrenados\nen COCO (yolov8m.pt)',
        color='#cfe2f3')

    # ── Bucle de entrenamiento ──────────────────────────────────────
    box(ax, 1, 7.5, 11, 2.2,
        'Bucle de entrenamiento (Ultralytics)\n'
        '— max 100 épocas, batch 24, imgsz 640, AMP\n'
        '— optimizador auto, lr0 = 0.01, momentum = 0.937\n'
        '— aumentos: mosaic, HSV, fliplr, scale, RandAugment, erasing',
        color='#cfe2f3', fontsize=9.5)

    # Loss + callbacks
    box(ax, 13, 7.5, 4, 1.0,
        'Pérdidas\nbox + cls + dfl',
        color='#e7e6f7', edge='#5b3da6', fontsize=8.5)
    box(ax, 13, 6.2, 4, 1.0,
        'Callback on_model_save\nempty_cache + gc',
        color='#e7e6f7', edge='#5b3da6', fontsize=8.5)

    # Early stopping
    box(ax, 18, 7.5, 3.5, 1.6,
        'Early stopping\npatience = 25\n(corta en ép. 67)',
        color='#fce5cd', edge='#b45f06', fontsize=9)

    # ── Mejor modelo ────────────────────────────────────────────────
    box(ax, 1, 4.5, 5, 1.4,
        'best.pt\n(mejor mAP50-95)\n— época 42 —',
        color='#d9ead3', edge='#38761d')
    box(ax, 6.7, 4.5, 5, 1.4,
        'last.pt\n(última época)',
        color='#d9ead3', edge='#38761d')
    box(ax, 12.5, 4.5, 5, 1.4,
        'epochN.pt (×6)\nsave_period = 10',
        color='#d9ead3', edge='#38761d')

    # ── Evaluación ──────────────────────────────────────────────────
    box(ax, 1.5, 1, 9, 2.0,
        'model.val(split="val")\n→ runs/plate_eval_val/\nmetrics_summary.json',
        color='#fff2cc', edge='#bf9000', fontsize=9.5)
    box(ax, 11.5, 1, 9, 2.0,
        'model.val(split="test")\n→ runs/plate_eval_test/\nmetrics_summary.json',
        color='#fff2cc', edge='#bf9000', fontsize=9.5)

    # ── Flechas ─────────────────────────────────────────────────────
    arrow(ax, 5.5, 12.8, 7, 13.4)
    arrow(ax, 5.5, 12.5, 7, 12.1)
    arrow(ax, 5.5, 12.2, 7, 10.9)

    arrow(ax, 11.5, 11.7, 13.5, 12.5)            # splits → modelo
    arrow(ax, 11.5, 12.5, 13.5, 12.8)
    arrow(ax, 11.5, 13.4, 13.5, 13.2)

    arrow(ax, 15.5, 12, 6.5, 9.7)                # modelo → bucle
    arrow(ax, 11.5, 12.5, 6.5, 9.7, label='fine-tuning')

    arrow(ax, 12, 8.6, 13, 8.0)                  # loop ↔ loss
    arrow(ax, 13, 8.5, 12, 8.0)
    arrow(ax, 13, 6.7, 12, 7.5)                  # callback ← bucle

    arrow(ax, 12, 8.0, 18, 8.3)                  # bucle → early stopping
    arrow(ax, 18, 8.0, 12, 7.8)

    arrow(ax, 6.5, 7.5, 3.5, 5.9)                # bucle → best
    arrow(ax, 6.5, 7.5, 9.2, 5.9)                # bucle → last
    arrow(ax, 6.5, 7.5, 15, 5.9)                 # bucle → epochN

    arrow(ax, 3.5, 4.5, 5.5, 3)                  # best → eval val
    arrow(ax, 3.5, 4.5, 16, 3)                   # best → eval test

    # Título
    fig.suptitle('Diseño experimental para el entrenamiento del detector de placas',
                 fontsize=12, y=0.97)

    legend_items = [
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#fff2cc',
               markeredgecolor='#bf9000', markersize=11, label='Entradas / salidas finales'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#cfe2f3',
               markeredgecolor='#1f4e79', markersize=11, label='Componente del modelo'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#d9ead3',
               markeredgecolor='#38761d', markersize=11, label='Artefactos persistidos'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#fce5cd',
               markeredgecolor='#b45f06', markersize=11, label='Mecanismo de control'),
        Line2D([0], [0], marker='s', color='w', markerfacecolor='#e7e6f7',
               markeredgecolor='#5b3da6', markersize=11, label='Hook / pérdida'),
    ]
    ax.legend(handles=legend_items, loc='lower right',
              bbox_to_anchor=(1.0, -0.05), fontsize=8, frameon=False, ncol=5)

    fig.tight_layout(rect=[0, 0.02, 1, 0.95])
    fig.savefig(OUT, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"OK: {OUT}")


if __name__ == '__main__':
    main()
