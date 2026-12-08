"""F1 — Sensor de borde: video -> YOLOv8m + ByteTrack -> cierre de track -> mejor
recorte -> EasyOCR -> evento v2 -> Kafka.

Reutiliza (importa, no copia) el código del Objetivo 2 en plate-ocr/src:
  * utils.load_config / normalize_colombian_plate / is_valid_plate
  * ocr_engines.EasyOcrEngine
y los mismos parámetros de plate-ocr/config/config_ocr.yaml (conf 0.5, imgsz 640,
bytetrack.yaml, padding 0.05, min_pixels 800). La regla del mejor recorte es la de
extract_crops.py (score = conf * sqrt(area)), pero el evento se emite cuando el
track se CIERRA (lleva `close_gap_frames` cuadros sin verse), no al final del video.

Modos:
  --mode realtime : respeta los fps del video (cuadro i se "captura" en t0 + i/fps).
                    Si el procesamiento se atrasa NO se descartan cuadros (para
                    conservar la equivalencia con el pipeline por lotes); el atraso
                    se registra y entra en la latencia.
  --mode fast     : procesa tan rápido como puede (capture_ts = reloj al leer el cuadro).

Salidas (results/raw/, sin versionar las que tienen placas):
  sensor_<run>_cam<id>.csv   una fila por track cerrado (contiene placas -> .gitignore)
  sensor_runs.csv            resumen por sensor (sin placas)
Los recortes se guardan en e2e/private/crops/<run>/ (fuera de git): EasyOcrEngine
recibe una ruta de imagen, igual que en la evaluación del Objetivo 2.
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import math
import os
import queue
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent
sys.path.insert(0, str(REPO / "plate-ocr" / "src"))
os.environ.setdefault("YOLO_OFFLINE", "1")

import cv2  # noqa: E402
import numpy as np  # noqa: E402
import yaml  # noqa: E402

from utils import load_config, is_valid_plate  # noqa: E402  (plate-ocr/src/utils.py)
from ocr_engines import EasyOcrEngine  # noqa: E402       (plate-ocr/src/ocr_engines.py)

SENSOR_COLS = ["run_id", "event_id", "camera_id", "track_id", "frame_first", "frame_best", "frame_last",
               "frame_close", "det_confidence", "area", "x1", "y1", "x2", "y2", "ocr_raw", "plate",
               "plate_valid", "ocr_confidence", "ocr_latency_ms", "capture_ts", "close_ts", "ocr_done_ts",
               "emit_ts", "kafka_ack_ts", "broker_ts", "kafka_error", "so_requested", "so_reason",
               "so_request_ts"]
RUNS_COLS = ["run_id", "camera_id", "mode", "frames", "video_s", "wall_s", "fps_vision", "infer_ms_mean",
             "infer_ms_p95", "lag_ms_mean", "lag_ms_p95", "lag_ms_max", "events", "gpu", "t0", "kafka"]
SO_RUNS_COLS = ["run_id", "camera_id", "so_threshold", "events", "so_requested"]


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="microseconds")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", default=str(E2E / "config" / "e2e.yaml"))
    p.add_argument("--run-id", required=True)
    p.add_argument("--camera-id", type=int, default=1001)
    p.add_argument("--mode", choices=["realtime", "fast"], default="realtime")
    p.add_argument("--video", default=None)
    p.add_argument("--no-kafka", action="store_true", help="No publica (verificación F1 fuera de línea)")
    p.add_argument("--start-at", type=float, default=None,
                   help="Epoch (s) en que arranca el reloj del video (sincroniza varios sensores)")
    p.add_argument("--out-dir", default=str(E2E / "results" / "raw"))
    p.add_argument("--so-threshold", type=float, default=None,
                   help="Activa la segunda opinión: deriva a OLMoCR si la placa es inválida/vacía "
                        "o si ocr_confidence < umbral (>1 = derivar todos los recortes)")
    return p.parse_args()


class Sensor:
    def __init__(self, args):
        self.args = args
        self.cfg = yaml.safe_load(open(args.config, encoding="utf-8"))
        self.ocr_cfg = load_config(REPO / self.cfg["paths"]["ocr_config"])
        cams = {c["id"]: c for c in self.cfg["cameras"]}
        self.cam = cams.get(args.camera_id, {"id": args.camera_id, "lat": None, "lon": None})
        self.video = Path(args.video) if args.video else REPO / self.cfg["paths"]["video"]
        self.weights = REPO / self.cfg["paths"]["weights"]
        det = self.ocr_cfg["detection"]
        self.conf = float(det["confidence"])
        self.tracker = det["tracker"]
        self.device = det["device"]
        self.imgsz = int(det["imgsz"])
        self.padding = float(self.ocr_cfg["crop"]["padding_ratio"])
        self.min_pixels = int(self.ocr_cfg["crop"]["min_pixels"])
        self.close_gap = int(self.cfg["sensor"]["close_gap_frames"])
        self.crops_dir = E2E / "private" / "crops" / args.run_id
        self.crops_dir.mkdir(parents=True, exist_ok=True)
        self.out_dir = Path(args.out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.rows: list[dict] = []
        self.rows_lock = threading.Lock()
        self.q: queue.Queue = queue.Queue()
        self.producer = None
        self.topic = self.cfg["kafka"]["topic"]
        self.so_topic = self.cfg["second_opinion"]["request_topic"]
        self._stop_poll = threading.Event()

    # ---------------- Kafka ----------------
    def init_kafka(self):
        if self.args.no_kafka:
            return
        from confluent_kafka import Producer
        conf = {"bootstrap.servers": self.cfg["kafka"]["bootstrap"]}
        conf.update({k: v for k, v in self.cfg["kafka"]["sensor_producer"].items()})
        self.producer = Producer(conf)
        # Hilo que atiende los callbacks de entrega (marca kafka_ack_ts sin retraso).
        threading.Thread(target=self._poll_loop, daemon=True).start()

    def _poll_loop(self):
        while not self._stop_poll.is_set():
            self.producer.poll(0.01)

    # ---------------- OCR + emisión ----------------
    def ocr_worker(self, ocr: EasyOcrEngine):
        while True:
            item = self.q.get()
            if item is None:
                self.q.task_done()
                return
            info, crop, close_ts = item
            tid = info["tid"]
            path = self.crops_dir / f"cam{self.cam['id']}_track_{tid:04d}.png"
            cv2.imwrite(str(path), crop)
            res = ocr.predict(path)
            ocr_done = time.time()
            plate = res.normalized or ""
            row = {
                "run_id": self.args.run_id, "event_id": str(uuid.uuid4()), "camera_id": self.cam["id"],
                "track_id": tid, "frame_first": info["first"], "frame_best": info["frame_idx"],
                "frame_last": info["last"], "frame_close": info.get("close_frame", ""),
                "det_confidence": round(info["conf"], 4), "area": int(info["area"]),
                "x1": info["bbox_p"][0], "y1": info["bbox_p"][1], "x2": info["bbox_p"][2], "y2": info["bbox_p"][3],
                "ocr_raw": res.raw_text, "plate": plate, "plate_valid": is_valid_plate(plate),
                "ocr_confidence": None if res.confidence is None else round(res.confidence, 4),
                "ocr_latency_ms": round(res.latency_ms, 2), "capture_ts": iso(info["cap_ts"]),
                "close_ts": iso(close_ts), "ocr_done_ts": iso(ocr_done), "emit_ts": "", "kafka_ack_ts": "",
                "broker_ts": "", "kafka_error": res.error or "",
                "so_requested": False, "so_reason": "", "so_request_ts": "",
            }
            # Regla de derivación a la segunda opinión (OLMoCR asíncrono).
            thr = self.args.so_threshold
            if thr is not None:
                if not row["plate_valid"]:
                    row["so_reason"] = "invalid_or_empty"
                elif res.confidence is None or res.confidence < thr:
                    row["so_reason"] = "low_conf"
                row["so_requested"] = bool(row["so_reason"])
            event = {
                "event_id": row["event_id"], "run_id": row["run_id"], "source": "video",
                "camera_id": row["camera_id"], "track_id": tid, "plate": plate,
                "plate_valid": row["plate_valid"], "ocr_engine": ocr.name,
                "ocr_confidence": row["ocr_confidence"], "det_confidence": row["det_confidence"],
                "bbox": [float(v) for v in info["bbox_p"]], "capture_ts": row["capture_ts"],
                "emit_ts": None, "latitude": self.cam.get("lat"), "longitude": self.cam.get("lon"),
                "so_requested": row["so_requested"],
            }
            with self.rows_lock:
                self.rows.append(row)
            if self.producer is not None:
                emit = time.time()
                row["emit_ts"] = event["emit_ts"] = iso(emit)

                def cb(err, msg, row=row):
                    row["kafka_ack_ts"] = iso(time.time())
                    if err is not None:
                        row["kafka_error"] = str(err)
                    else:
                        _, ts_ms = msg.timestamp()
                        row["broker_ts"] = iso(ts_ms / 1000.0)

                self.producer.produce(self.topic, key=str(self.cam["id"]).encode(),
                                      value=json.dumps(event).encode(), on_delivery=cb)
                if row["so_requested"]:
                    # El recorte viaja en base64 por un topic aparte de retención corta;
                    # la ruta en línea no espera la respuesta.
                    _, buf = cv2.imencode(".png", crop)
                    row["so_request_ts"] = iso(time.time())
                    req = {"event_id": row["event_id"], "run_id": row["run_id"],
                           "camera_id": row["camera_id"], "track_id": tid,
                           "capture_ts": row["capture_ts"], "request_ts": row["so_request_ts"],
                           "online_plate": plate, "online_confidence": row["ocr_confidence"],
                           "reason": row["so_reason"],
                           "crop_png_b64": base64.b64encode(buf.tobytes()).decode("ascii")}
                    self.producer.produce(self.so_topic, key=row["event_id"].encode(),
                                          value=json.dumps(req).encode())
            self.q.task_done()

    # ---------------- Bucle de visión ----------------
    def close_track(self, info, close_frame, close_ts):
        if info.get("crop") is None:   # nunca tuvo un recorte válido
            return
        info["close_frame"] = close_frame
        self.q.put((info, info["crop"], close_ts))
        info["crop"] = None

    def run(self):
        import torch
        from ultralytics import YOLO

        gpu = torch.cuda.get_device_name(0) if torch.cuda.is_available() else "cpu"
        model = YOLO(str(self.weights))
        ocr = EasyOcrEngine(languages=self.ocr_cfg["ocr"]["easyocr"]["languages"],
                            gpu=bool(self.ocr_cfg["ocr"]["easyocr"]["gpu"]))
        ocr._lazy_init()
        # Calentamiento (fuera del reloj): una inferencia de cada modelo.
        dummy = np.zeros((480, 848, 3), dtype=np.uint8)
        model.predict(dummy, conf=self.conf, imgsz=self.imgsz, device=self.device, verbose=False)
        ocr._reader.readtext(np.zeros((60, 160, 3), dtype=np.uint8))
        self.init_kafka()
        worker = threading.Thread(target=self.ocr_worker, args=(ocr,), daemon=True)
        worker.start()

        cap = cv2.VideoCapture(str(self.video))
        if not cap.isOpened():
            sys.exit(f"No se pudo abrir el video: {self.video}")
        fps = cap.get(cv2.CAP_PROP_FPS) or 30.0
        width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
        height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))

        if self.args.start_at:
            while time.time() < self.args.start_at:
                time.sleep(min(0.05, max(0.0, self.args.start_at - time.time())))
        t0 = time.time()
        realtime = self.args.mode == "realtime"
        open_tracks: dict[int, dict] = {}
        infer_ms, lags = [], []
        i = -1
        while True:
            i += 1
            if realtime:
                target = t0 + i / fps
                now = time.time()
                if now < target:
                    time.sleep(target - now)
            ok, frame = cap.read()
            if not ok:
                break
            cap_ts = target if realtime else time.time()
            ti = time.perf_counter()
            result = model.track(frame, persist=True, tracker=self.tracker, conf=self.conf,
                                 device=self.device, imgsz=self.imgsz, verbose=False)[0]
            infer_ms.append((time.perf_counter() - ti) * 1000)
            if result.boxes is not None and result.boxes.id is not None:
                ids = result.boxes.id.int().cpu().tolist()
                confs = result.boxes.conf.cpu().tolist()
                xyxy = result.boxes.xyxy.cpu().tolist()
                for tid, c, (x1, y1, x2, y2) in zip(ids, confs, xyxy):
                    area = max(0.0, x2 - x1) * max(0.0, y2 - y1)
                    # El track sigue "vivo" mientras ByteTrack lo vea, aunque la caja
                    # sea pequeña: así no se parte en dos eventos un mismo track_id.
                    info = open_tracks.get(tid)
                    if info is None:
                        info = open_tracks[tid] = {"tid": tid, "score": -1.0, "first": i}
                    info["last"] = i
                    if area < self.min_pixels:   # mismo filtro que extract_crops.py
                        continue
                    score = c * math.sqrt(area)
                    if score > info["score"]:
                        bw, bh = x2 - x1, y2 - y1
                        px, py = bw * self.padding, bh * self.padding
                        x1p = max(0, int(x1 - px)); y1p = max(0, int(y1 - py))
                        x2p = min(width, int(x2 + px)); y2p = min(height, int(y2 + py))
                        if x2p <= x1p or y2p <= y1p:
                            continue
                        info.update(score=score, conf=c, frame_idx=i, area=area, cap_ts=cap_ts,
                                    bbox_p=(x1p, y1p, x2p, y2p),
                                    crop=frame[y1p:y2p, x1p:x2p].copy())
            # Cierre de tracks que llevan close_gap cuadros sin verse.
            now = time.time()
            for tid in [t for t, inf in open_tracks.items() if i - inf["last"] > self.close_gap]:
                self.close_track(open_tracks.pop(tid), i, now)
            if realtime:
                lags.append((time.time() - target) * 1000)
        n_frames = i
        wall = time.time() - t0
        # Fin del video: se cierran los tracks abiertos.
        now = time.time()
        for tid in list(open_tracks):
            self.close_track(open_tracks.pop(tid), n_frames, now)
        cap.release()
        self.q.put(None)
        self.q.join()
        if self.producer is not None:
            self.producer.flush(30)
            self._stop_poll.set()

        self.write_outputs(n_frames, fps, wall, infer_ms, lags, gpu, t0)

    def write_outputs(self, n_frames, fps, wall, infer_ms, lags, gpu, t0):
        rows = sorted(self.rows, key=lambda r: r["track_id"])
        out = self.out_dir / f"sensor_{self.args.run_id}_cam{self.cam['id']}.csv"
        with open(out, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=SENSOR_COLS)
            w.writeheader()
            w.writerows(rows)
        runs = self.out_dir / "sensor_runs.csv"
        new = not runs.exists()
        im = np.array(infer_ms) if infer_ms else np.array([0.0])
        lg = np.array(lags) if lags else np.array([0.0])
        with open(runs, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=RUNS_COLS)
            if new:
                w.writeheader()
            w.writerow({
                "run_id": self.args.run_id, "camera_id": self.cam["id"], "mode": self.args.mode,
                "frames": n_frames, "video_s": round(n_frames / fps, 3), "wall_s": round(wall, 3),
                "fps_vision": round(n_frames / wall, 2), "infer_ms_mean": round(float(im.mean()), 2),
                "infer_ms_p95": round(float(np.percentile(im, 95)), 2),
                "lag_ms_mean": round(float(lg.mean()), 1), "lag_ms_p95": round(float(np.percentile(lg, 95)), 1),
                "lag_ms_max": round(float(lg.max()), 1), "events": len(rows), "gpu": gpu, "t0": iso(t0),
                "kafka": not self.args.no_kafka,
            })
        if self.args.so_threshold is not None:   # resumen de la derivación (sin placas)
            so_runs = self.out_dir / "so_sensor_runs.csv"
            new = not so_runs.exists()
            with open(so_runs, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=SO_RUNS_COLS)
                if new:
                    w.writeheader()
                w.writerow({"run_id": self.args.run_id, "camera_id": self.cam["id"],
                            "so_threshold": self.args.so_threshold, "events": len(rows),
                            "so_requested": sum(1 for r in rows if r["so_requested"])})
        print(f"[sensor cam{self.cam['id']}] {self.args.run_id}: {n_frames} cuadros en {wall:.1f} s "
              f"({n_frames / wall:.1f} fps), {len(rows)} eventos -> {out.name}", flush=True)


if __name__ == "__main__":
    Sensor(parse_args()).run()
