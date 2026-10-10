"""
Evaluación completa del modelo entrenado para la tesis.

Genera métricas en los splits val y test usando best.pt,
y guarda un reporte consolidado en runs/thesis_eval/<run_name>/.

Uso:
    python plate-detection/evaluate.py
        # usa el default (yolov8m original de runs-example/detect/train8)

    python plate-detection/evaluate.py --model train1/weights/best.pt
        # evalua otro modelo (e.g. yolov8n nuevo en train1/)
"""

import argparse
import csv
import json
import os

from ultralytics import YOLO


DEFAULT_MODEL = os.path.join('runs-example', 'detect', 'train8', 'weights', 'best.pt')
CONFIG_PATH = os.path.join(
    os.getcwd(), 'plate-detection', 'config', 'config_plate.yaml')


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--model', default=DEFAULT_MODEL,
                   help='Ruta a best.pt o last.pt (default: %(default)s)')
    p.add_argument('--name', default=None,
                   help='Nombre del run de evaluación (default: derivado del path del modelo)')
    return p.parse_args()


def eval_split(model, split, run_name):
    return model.val(
        data=CONFIG_PATH,
        split=split,
        device=0,
        save_json=True,
        plots=True,
        project='runs/thesis_eval',
        name=f'{run_name}_{split}',
    )


def extract_metrics(metrics, split):
    rd = metrics.results_dict
    speed = metrics.speed  # ms/img
    inf = speed.get('inference')
    return {
        'split': split,
        'precision': rd.get('metrics/precision(B)'),
        'recall': rd.get('metrics/recall(B)'),
        'mAP50': rd.get('metrics/mAP50(B)'),
        'mAP50_95': rd.get('metrics/mAP50-95(B)'),
        'fitness': rd.get('fitness'),
        'speed_preprocess_ms': speed.get('preprocess'),
        'speed_inference_ms': inf,
        'speed_postprocess_ms': speed.get('postprocess'),
        'fps_estimate': round(1000 / inf, 1) if inf else None,
    }


def load_training_curve(results_csv):
    if not os.path.exists(results_csv):
        return None
    with open(results_csv, newline='') as f:
        return [{k.strip(): v.strip() for k, v in row.items()}
                for row in csv.DictReader(f)]


if __name__ == '__main__':
    args = parse_args()

    if not os.path.exists(args.model):
        raise SystemExit(f"Modelo no encontrado: {args.model}")

    # El results.csv está en el directorio del run (2 niveles arriba de weights/best.pt)
    run_dir = os.path.dirname(os.path.dirname(os.path.abspath(args.model)))
    results_csv = os.path.join(run_dir, 'results.csv')
    args_yaml = os.path.join(run_dir, 'args.yaml')

    # Nombre derivado: e.g. train8 o train1
    run_name = args.name or os.path.basename(run_dir)

    # Detectar arquitectura desde args.yaml si existe
    architecture = 'unknown'
    if os.path.exists(args_yaml):
        with open(args_yaml) as f:
            for line in f:
                if line.startswith('model:'):
                    architecture = line.split(':', 1)[1].strip()
                    break

    print(f"Modelo:       {args.model}")
    print(f"Arquitectura: {architecture}")
    print(f"Run name:     {run_name}")
    print()

    model = YOLO(args.model)

    print("=== Evaluando en split: val (conjunto de validación) ===")
    m_val = eval_split(model, 'val', run_name)
    r_val = extract_metrics(m_val, 'val')

    print("\n=== Evaluando en split: test (conjunto de prueba) ===")
    m_test = eval_split(model, 'test', run_name)
    r_test = extract_metrics(m_test, 'test')

    # --- Curva de entrenamiento ---
    training_curve = load_training_curve(results_csv)
    training_block = {}
    if training_curve:
        best_epoch = max(
            training_curve,
            key=lambda r: float(r.get('metrics/mAP50-95(B)', 0)))
        last_epoch = training_curve[-1]
        training_block = {
            'epochs_completed': len(training_curve),
            'best_epoch': int(best_epoch['epoch']),
            'best_epoch_metrics': {
                'mAP50': float(best_epoch['metrics/mAP50(B)']),
                'mAP50_95': float(best_epoch['metrics/mAP50-95(B)']),
                'precision': float(best_epoch['metrics/precision(B)']),
                'recall': float(best_epoch['metrics/recall(B)']),
                'val_box_loss': float(best_epoch['val/box_loss']),
            },
            'final_epoch_metrics': {
                'mAP50': float(last_epoch['metrics/mAP50(B)']),
                'mAP50_95': float(last_epoch['metrics/mAP50-95(B)']),
                'val_box_loss': float(last_epoch['val/box_loss']),
            },
        }
    else:
        print(f"AVISO: results.csv no encontrado en {results_csv}")

    # --- Reporte consolidado ---
    report = {
        'model': args.model,
        'architecture': architecture,
        'config': CONFIG_PATH,
        'training': training_block,
        'evaluation': {
            'val': r_val,
            'test': r_test,
        }
    }

    out_dir = os.path.join('runs', 'thesis_eval', run_name)
    os.makedirs(out_dir, exist_ok=True)
    report_path = os.path.join(out_dir, 'thesis_metrics.json')
    with open(report_path, 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    # --- Tabla de resultados ---
    print("\n" + "=" * 60)
    print(f"RESULTADOS — {run_name} ({architecture})")
    print("=" * 60)
    if training_block:
        print(f"Épocas:       {training_block['epochs_completed']}")
        print(f"Mejor época:  {training_block['best_epoch']}")
    print()
    print(f"{'Métrica':<14} {'Val':>10} {'Test':>10}")
    print("-" * 36)
    for key, label in [
        ('precision', 'Precision'),
        ('recall', 'Recall'),
        ('mAP50', 'mAP@50'),
        ('mAP50_95', 'mAP@50-95'),
    ]:
        print(f"{label:<14} {r_val[key]:>10.4f} {r_test[key]:>10.4f}")
    print()
    print(f"Inferencia (ms/img):")
    print(f"  Val  — {r_val['speed_inference_ms']:.2f} ms  (~{r_val['fps_estimate']} FPS)")
    print(f"  Test — {r_test['speed_inference_ms']:.2f} ms  (~{r_test['fps_estimate']} FPS)")
    print()
    print(f"Reporte: {report_path}")
