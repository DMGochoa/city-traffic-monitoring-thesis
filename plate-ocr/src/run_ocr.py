"""Pipeline 2 — itera tracks.csv × engines y appendea a predictions.csv.

Idempotente: si una fila (crop_path, engine) ya existe en predictions.csv, salta.

Uso:
    python plate-ocr/src/run_ocr.py
    python plate-ocr/src/run_ocr.py --engines tesseract,easyocr
    python plate-ocr/src/run_ocr.py --engines gemma
"""

import argparse
import csv
import sys
from pathlib import Path

from dotenv import load_dotenv
from tqdm import tqdm

from utils import load_config, project_root, repo_root
from ocr_engines import build_engines


PRED_COLS = ['crop_path', 'track_id', 'engine', 'raw_text', 'normalized',
             'confidence', 'latency_ms', 'error']


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', default=None,
                   help='Ruta al config_ocr.yaml')
    p.add_argument('--engines', default=None,
                   help='CSV de motores a correr (default: los del config). Ej: tesseract,easyocr')
    p.add_argument('--force', action='store_true',
                   help='Re-corre todo, ignorando filas previas en predictions.csv')
    return p.parse_args()


def load_existing_keys(pred_path: Path) -> set[tuple[str, str]]:
    if not pred_path.exists():
        return set()
    keys = set()
    with open(pred_path, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            keys.add((row['crop_path'], row['engine']))
    return keys


def append_row(pred_path: Path, row: dict):
    new_file = not pred_path.exists()
    with open(pred_path, 'a', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=PRED_COLS)
        if new_file:
            w.writeheader()
        w.writerow({k: row.get(k, '') for k in PRED_COLS})


def main() -> int:
    args = parse_args()
    root = project_root()

    cfg_path = Path(args.config) if args.config else root / 'config' / 'config_ocr.yaml'
    cfg = load_config(cfg_path)

    # Carga .env si existe (LMSTUDIO_*)
    env_path = root / '.env'
    if env_path.exists():
        load_dotenv(env_path)

    tracks_csv = root / 'data' / 'trusted' / 'tracks.csv'
    pred_csv = root / 'data' / 'refined' / 'predictions.csv'
    pred_csv.parent.mkdir(parents=True, exist_ok=True)

    if not tracks_csv.exists():
        sys.exit(f"No existe {tracks_csv}. Corré primero extract_crops.py")

    engines_names = (args.engines.split(',') if args.engines
                     else cfg['ocr']['engines'])
    engines_names = [e.strip() for e in engines_names if e.strip()]

    print(f"Engines: {engines_names}")
    engines = build_engines(cfg['ocr'], engines_names)

    if args.force and pred_csv.exists():
        # Reescribe filtrando los engines que vamos a re-correr
        keep_rows = []
        with open(pred_csv, newline='', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                if row['engine'] not in engines_names:
                    keep_rows.append(row)
        with open(pred_csv, 'w', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, fieldnames=PRED_COLS)
            w.writeheader()
            w.writerows(keep_rows)

    existing = load_existing_keys(pred_csv)

    # Carga tracks
    with open(tracks_csv, newline='', encoding='utf-8') as f:
        tracks = list(csv.DictReader(f))
    print(f"Tracks:  {len(tracks)}")
    print()

    repo = repo_root()
    total_planned = sum(1 for t in tracks for e in engines
                        if (t['crop_path'], e.name) not in existing)
    if total_planned == 0:
        print("Nada por hacer. Todas las (crop, engine) ya están en predictions.csv")
        return 0

    pbar = tqdm(total=total_planned, desc='OCR', unit='pred')
    for track in tracks:
        crop_rel = track['crop_path']
        crop_abs = (repo / crop_rel).resolve()
        if not crop_abs.exists():
            print(f"  WARN: no existe {crop_abs}, salto track {track['track_id']}")
            continue
        for engine in engines:
            key = (crop_rel, engine.name)
            if key in existing:
                continue
            res = engine.predict(crop_abs)
            append_row(pred_csv, {
                'crop_path': crop_rel,
                'track_id': track['track_id'],
                'engine': engine.name,
                'raw_text': res.raw_text,
                'normalized': res.normalized,
                'confidence': '' if res.confidence is None else round(res.confidence, 4),
                'latency_ms': round(res.latency_ms, 2),
                'error': res.error,
            })
            existing.add(key)
            pbar.update(1)
    pbar.close()

    print()
    print(f"OK. Predicciones en {pred_csv}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
