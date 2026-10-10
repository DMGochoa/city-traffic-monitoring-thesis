"""Pipeline 1 — video → tracking → mejor crop por placa única.

Lee un video MP4, corre el detector YOLOv8 entrenado con tracking ByteTrack,
y para cada track ID se queda con un único frame: el que maximice
``score = confianza × sqrt(area)``. Recorta ese frame, lo guarda como PNG en
``data/trusted/crops/track_{id:04d}.png`` y registra metadata en
``data/trusted/tracks.csv``.

Uso:
    python plate-ocr/src/extract_crops.py
    python plate-ocr/src/extract_crops.py --video data/raw/otro.mp4 --force
"""

import argparse
import csv
import math
import os
import sys
from pathlib import Path

# Desactivar el auto-update de ultralytics (puede arrastrar deps incompatibles
# como numpy 2.x al venv del sistema fuera de control).
os.environ.setdefault('YOLO_OFFLINE', '1')

import cv2
from ultralytics import YOLO

from utils import load_config, project_root, repo_root


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', default=None,
                   help='Ruta al config_ocr.yaml (default: plate-ocr/config/config_ocr.yaml)')
    p.add_argument('--video', default=None,
                   help='Path al video (sobreescribe el del config).')
    p.add_argument('--force', action='store_true',
                   help='Re-extrae aunque ya exista tracks.csv.')
    return p.parse_args()


def resolve_path(p: str, base: Path) -> Path:
    """Resuelve `p` relativo a `base` si es relativo, si no respeta el absoluto."""
    path = Path(p)
    return path if path.is_absolute() else (base / path).resolve()


def main() -> int:
    args = parse_args()
    root = project_root()

    cfg_path = Path(args.config) if args.config else root / 'config' / 'config_ocr.yaml'
    cfg = load_config(cfg_path)

    video_path = resolve_path(args.video or cfg['video']['path'], root)
    weights = resolve_path(cfg['detection']['weights'], root)
    out_dir = root / 'data' / 'trusted'
    crops_dir = out_dir / 'crops'
    crops_dir.mkdir(parents=True, exist_ok=True)
    tracks_csv = out_dir / 'tracks.csv'

    if not video_path.exists():
        sys.exit(f"Video no encontrado: {video_path}")
    if not weights.exists():
        sys.exit(f"Pesos no encontrados: {weights}")

    if tracks_csv.exists() and any(crops_dir.glob('track_*.png')) and not args.force:
        print(f"Ya existe {tracks_csv} con crops. Usá --force para regenerar.")
        return 0

    print(f"Video:    {video_path}")
    print(f"Pesos:    {weights}")
    print(f"Salida:   {out_dir}")
    print()

    model = YOLO(str(weights))
    conf = float(cfg['detection']['confidence'])
    tracker = cfg['detection']['tracker']
    device = cfg['detection']['device']
    imgsz = int(cfg['detection']['imgsz'])
    padding_ratio = float(cfg['crop']['padding_ratio'])
    min_pixels = int(cfg['crop']['min_pixels'])

    # best_by_id[track_id] = {score, conf, frame_idx, bbox(x1,y1,x2,y2)}
    best_by_id: dict[int, dict] = {}

    print("Corriendo tracking…")
    stream = model.track(
        source=str(video_path),
        stream=True,
        persist=True,
        tracker=tracker,
        conf=conf,
        device=device,
        imgsz=imgsz,
        verbose=False,
    )

    frame_idx = -1
    for result in stream:
        frame_idx += 1
        if result.boxes is None or result.boxes.id is None:
            continue
        ids = result.boxes.id.int().cpu().tolist()
        confs = result.boxes.conf.cpu().tolist()
        xyxy = result.boxes.xyxy.cpu().tolist()
        for tid, c, (x1, y1, x2, y2) in zip(ids, confs, xyxy):
            area = max(0.0, x2 - x1) * max(0.0, y2 - y1)
            if area < min_pixels:
                continue
            score = c * math.sqrt(area)
            prev = best_by_id.get(tid)
            if prev is None or score > prev['score']:
                best_by_id[tid] = {
                    'score': score,
                    'conf': c,
                    'frame_idx': frame_idx,
                    'bbox': (x1, y1, x2, y2),
                    'area': area,
                }

    print(f"Frames procesados: {frame_idx + 1}")
    print(f"Tracks únicos:     {len(best_by_id)}")

    if not best_by_id:
        print("No se detectó ninguna placa en el video.")
        with open(tracks_csv, 'w', newline='', encoding='utf-8') as f:
            csv.writer(f).writerow(['track_id', 'frame_best', 'conf', 'area', 'x1', 'y1', 'x2', 'y2', 'crop_path'])
        return 0

    # Segunda pasada: extraer los frames específicos para hacer los crops sin padding
    # baboso (hacerlo desde result.orig_img sería más simple pero requiere mantener
    # los frames en memoria; por ahora hacemos seek explícito).
    print("Extrayendo crops…")
    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        sys.exit(f"No se pudo abrir el video con OpenCV: {video_path}")
    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))

    # Ordenar por frame_idx para minimizar seeks (SEEK lineal hacia adelante es eficiente)
    rows = []
    for tid, info in sorted(best_by_id.items(), key=lambda kv: kv[1]['frame_idx']):
        cap.set(cv2.CAP_PROP_POS_FRAMES, info['frame_idx'])
        ok, frame = cap.read()
        if not ok or frame is None:
            print(f"  WARN: no se pudo leer frame {info['frame_idx']} para track {tid}")
            continue
        x1, y1, x2, y2 = info['bbox']
        # Padding + clip a los bordes
        bw, bh = x2 - x1, y2 - y1
        px, py = bw * padding_ratio, bh * padding_ratio
        x1p = max(0, int(x1 - px)); y1p = max(0, int(y1 - py))
        x2p = min(width, int(x2 + px)); y2p = min(height, int(y2 + py))
        if x2p <= x1p or y2p <= y1p:
            print(f"  WARN: bbox inválido para track {tid}, salto")
            continue
        crop = frame[y1p:y2p, x1p:x2p]
        crop_name = f"track_{tid:04d}.png"
        crop_path = crops_dir / crop_name
        cv2.imwrite(str(crop_path), crop)
        rows.append({
            'track_id': tid,
            'frame_best': info['frame_idx'],
            'conf': round(info['conf'], 4),
            'area': int(info['area']),
            'x1': x1p, 'y1': y1p, 'x2': x2p, 'y2': y2p,
            'crop_path': str(crop_path.relative_to(repo_root())).replace('\\', '/'),
        })

    cap.release()

    # Limpiar crops huérfanos si --force (los que ya no corresponden a track actual)
    if args.force:
        keep = {f"track_{r['track_id']:04d}.png" for r in rows}
        for old in crops_dir.glob('track_*.png'):
            if old.name not in keep:
                old.unlink()

    # Escribir tracks.csv
    cols = ['track_id', 'frame_best', 'conf', 'area', 'x1', 'y1', 'x2', 'y2', 'crop_path']
    with open(tracks_csv, 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)

    print()
    print(f"OK. {len(rows)} crops guardados.")
    print(f"  - Crops:  {crops_dir}")
    print(f"  - Index:  {tracks_csv}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
