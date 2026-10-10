"""Pipeline 4 — métricas comparativas por motor.

Lee predictions.csv y reviewed.csv, hace join por crop_path y computa por engine:
  - Accuracy exacto (normalized == ground_truth, ambos pueden ser '')
  - CER (Character Error Rate) sobre normalized vs ground_truth
  - Tasa de detección de vacíos (verdaderos negativos)
  - Latencia promedio (ms/img)

Imprime tabla en consola y escribe:
  - data/refined/evaluation_report.json
  - data/refined/evaluation_report.tex   (tabla LaTeX en español)
"""

import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean

from utils import cer, project_root


ENGINE_LABELS = {
    'tesseract': 'Tesseract',
    'easyocr': 'EasyOCR',
    'gemma': 'Gemma (LM Studio)',
}


def load_predictions(path: Path) -> list[dict]:
    if not path.exists():
        sys.exit(f"No existe {path}. Corré primero run_ocr.py")
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))


def load_reviewed(path: Path) -> dict[str, str]:
    if not path.exists():
        sys.exit(f"No existe {path}. Corré primero review_gui.py")
    with open(path, newline='', encoding='utf-8') as f:
        return {r['crop_path']: r['ground_truth'] for r in csv.DictReader(f)}


def compute_metrics(predictions: list[dict], gt: dict[str, str]) -> dict:
    """Agrupa por engine y calcula métricas restringidas a crops con ground truth."""
    by_engine: dict[str, list[dict]] = defaultdict(list)
    for row in predictions:
        if row['crop_path'] in gt:
            by_engine[row['engine']].append(row)

    out: dict[str, dict] = {}
    for engine, rows in by_engine.items():
        n = len(rows)
        if n == 0:
            continue
        exact, cer_vals, latencies, empty_correct, empty_total = 0, [], [], 0, 0
        errors = 0
        for r in rows:
            truth = gt[r['crop_path']]
            pred = r['normalized']
            if r.get('error'):
                errors += 1
            if pred == truth:
                exact += 1
            cer_vals.append(cer(pred, truth))
            try:
                latencies.append(float(r['latency_ms']))
            except (ValueError, TypeError):
                pass
            if not truth:
                empty_total += 1
                if not pred:
                    empty_correct += 1
        out[engine] = {
            'n': n,
            'exact_accuracy': exact / n,
            'mean_cer': mean(cer_vals) if cer_vals else 0.0,
            'mean_latency_ms': mean(latencies) if latencies else 0.0,
            'empty_recall': (empty_correct / empty_total) if empty_total else None,
            'errors': errors,
        }
    return out


def print_table(metrics: dict):
    print()
    print("=" * 78)
    print(f"{'Engine':<20} {'N':>5} {'Acc':>8} {'CER':>8} {'Lat ms':>10} {'Vacío rec.':>12} {'Err':>5}")
    print("-" * 78)
    for engine, m in metrics.items():
        empty_str = f"{m['empty_recall']:.3f}" if m['empty_recall'] is not None else '—'
        print(f"{ENGINE_LABELS.get(engine, engine):<20} "
              f"{m['n']:>5d} "
              f"{m['exact_accuracy']:>8.3f} "
              f"{m['mean_cer']:>8.3f} "
              f"{m['mean_latency_ms']:>10.1f} "
              f"{empty_str:>12s} "
              f"{m['errors']:>5d}")
    print("=" * 78)


def write_json(metrics: dict, n_total_reviewed: int, path: Path):
    payload = {
        'n_reviewed': n_total_reviewed,
        'engines': metrics,
    }
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)


def write_latex(metrics: dict, path: Path, n_reviewed: int):
    rows = []
    for engine, m in metrics.items():
        label = ENGINE_LABELS.get(engine, engine)
        empty = f"{m['empty_recall']:.2f}" if m['empty_recall'] is not None else '---'
        rows.append(
            f"{label} & {m['n']} & {m['exact_accuracy']:.3f} & {m['mean_cer']:.3f} "
            f"& {m['mean_latency_ms']:.1f} & {empty} \\\\"
        )

    body = '\n'.join(rows)
    tex = f"""\\begin{{table}}[H]
\\centering
\\caption{{Comparación de motores de OCR sobre los crops generados por el modelo de detección. Resultados sobre {n_reviewed} placas etiquetadas manualmente.}}
\\label{{tab:ocr_comparativa}}
\\begin{{tabular}}{{lcccccc}}
\\hline
\\textbf{{Motor}} & \\textbf{{N}} & \\textbf{{Accuracy}} & \\textbf{{CER}} & \\textbf{{Latencia (ms)}} & \\textbf{{Recall vacíos}} \\\\
\\hline
{body}
\\hline
\\end{{tabular}}
\\end{{table}}
"""
    with open(path, 'w', encoding='utf-8') as f:
        f.write(tex)


def main() -> int:
    root = project_root()
    refined = root / 'data' / 'refined'
    pred_csv = refined / 'predictions.csv'
    review_csv = refined / 'reviewed.csv'

    predictions = load_predictions(pred_csv)
    gt = load_reviewed(review_csv)

    if not gt:
        sys.exit("reviewed.csv está vacío. Corré review_gui.py primero.")

    metrics = compute_metrics(predictions, gt)
    if not metrics:
        sys.exit("Ninguna predicción coincide con crops revisados. Verificá que run_ocr.py corrió sobre los mismos crops.")

    print_table(metrics)

    json_path = refined / 'evaluation_report.json'
    tex_path = refined / 'evaluation_report.tex'
    write_json(metrics, len(gt), json_path)
    write_latex(metrics, tex_path, len(gt))

    print()
    print(f"Reporte JSON:  {json_path}")
    print(f"Tabla LaTeX:   {tex_path}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
