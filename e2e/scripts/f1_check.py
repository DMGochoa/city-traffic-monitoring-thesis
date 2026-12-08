"""Criterio de aceptación de F1: el sensor en flujo (evento al cerrar cada track)
reproduce el pipeline por lotes del Objetivo 2.

Compara sensor_<run>_cam1001.csv con plate-ocr/data/trusted/tracks.csv (mismo
track_id, cuadro del mejor recorte y caja) y con las lecturas de EasyOCR de
plate-ocr/data/refined/predictions.csv. Escribe results/raw/f1_check_<run>.csv
SIN placas (solo indicadores de coincidencia).
"""
import argparse
from pathlib import Path

import pandas as pd

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent
RAW = E2E / "results" / "raw"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--camera-id", type=int, default=1001)
    a = p.parse_args()
    s = pd.read_csv(RAW / f"sensor_{a.run_id}_cam{a.camera_id}.csv", keep_default_na=False)
    t = pd.read_csv(REPO / "plate-ocr/data/trusted/tracks.csv")
    pr = pd.read_csv(REPO / "plate-ocr/data/refined/predictions.csv", keep_default_na=False)
    pr = pr[pr.engine == "easyocr"][["track_id", "normalized"]]
    m = (s.merge(t, on="track_id", how="outer", suffixes=("_stream", "_batch"), indicator=True)
          .merge(pr, on="track_id", how="left"))
    out = pd.DataFrame({
        "run_id": a.run_id,
        "track_id": m.track_id,
        "in_stream": m._merge.isin(["both", "left_only"]),
        "in_batch": m._merge.isin(["both", "right_only"]),
        "frame_best_stream": m.frame_best_stream,
        "frame_best_batch": m.frame_best_batch,
        "same_frame": m.frame_best_stream == m.frame_best_batch,
        "same_bbox": (m.x1_stream == m.x1_batch) & (m.y1_stream == m.y1_batch)
                     & (m.x2_stream == m.x2_batch) & (m.y2_stream == m.y2_batch),
        "same_det_conf": (m.det_confidence - m.conf).abs() < 1e-4,
        "same_reading_as_obj2_easyocr": m.plate.fillna("") == m.normalized.fillna(""),
    })
    out.to_csv(RAW / f"f1_check_{a.run_id}.csv", index=False)
    print(f"eventos stream={int(out.in_stream.sum())}  tracks lote={int(out.in_batch.sum())}  "
          f"mismo cuadro={int(out.same_frame.sum())}  misma caja={int(out.same_bbox.sum())}  "
          f"misma lectura={int(out.same_reading_as_obj2_easyocr.sum())}")


if __name__ == "__main__":
    main()
