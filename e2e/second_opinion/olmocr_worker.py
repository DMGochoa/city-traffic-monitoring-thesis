"""Segunda opinión asíncrona: consume `ocr-second-opinion`, llama a OLMoCR (LM Studio)
y publica la corrección en `plate-corrections`.

Reutiliza (importa) el motor del Objetivo 2: plate-ocr/src/ocr_engines.build_engines
con el bloque `ocr.olmocr` de plate-ocr/config/config_ocr.yaml (allenai/olmocr-2-7b,
max_tokens 256, timeout 60 s, 2 reintentos, temperature 0), y normaliza con
utils.normalize_colombian_plate (lo hace el propio motor) / is_valid_plate.

La URL de LM Studio sale de e2e/config/e2e.yaml (second_opinion.lmstudio_base_url) o
de la variable LMSTUDIO_BASE_URL; plate-ocr/.env no se lee ni se modifica.

Una solicitud a la vez (LM Studio atiende en serie). Registro por solicitud en
results/raw/second_opinion_<run>.csv (contiene placas -> fuera de git).
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent
sys.path.insert(0, str(REPO / "plate-ocr" / "src"))

import yaml  # noqa: E402

from utils import load_config, is_valid_plate  # noqa: E402
from ocr_engines import build_engines  # noqa: E402

COLS = ["run_id", "event_id", "camera_id", "track_id", "reason", "online_plate", "online_confidence",
        "so_raw", "so_plate", "so_valid", "latency_ms", "attempts", "error", "capture_ts", "request_ts",
        "consume_ts", "so_done_ts", "correction_emit_ts"]


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="microseconds")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", default=str(E2E / "config" / "e2e.yaml"))
    p.add_argument("--out-dir", default=str(E2E / "results" / "raw"))
    p.add_argument("--group", default="e2e-second-opinion")
    args = p.parse_args()

    cfg = yaml.safe_load(open(args.config, encoding="utf-8"))
    so = cfg["second_opinion"]
    os.environ.setdefault("LMSTUDIO_BASE_URL", so["lmstudio_base_url"])
    os.environ.setdefault("LMSTUDIO_API_KEY", "lm-studio")
    ocr_cfg = load_config(REPO / cfg["paths"]["ocr_config"])
    engine = build_engines(ocr_cfg["ocr"], [so["engine"]])[0]
    engine._lazy_init()
    print(f"[so] motor {engine.name} -> {engine._model_id} @ {os.environ['LMSTUDIO_BASE_URL']}", flush=True)

    from confluent_kafka import Consumer, Producer
    consumer = Consumer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "group.id": args.group,
                         "auto.offset.reset": "earliest", "enable.auto.commit": True,
                         "fetch.message.max.bytes": 5242880})
    consumer.subscribe([so["request_topic"]])
    producer = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap"], **cfg["kafka"]["sensor_producer"]})

    tmp = E2E / "private" / "so_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    out_dir = Path(args.out_dir)
    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    stop_file = E2E / "private" / "so_worker.stop"
    if stop_file.exists():
        stop_file.unlink()

    n = 0
    while not stop["flag"] and not stop_file.exists():
        msg = consumer.poll(0.2)
        if msg is None:
            continue
        if msg.error():
            print(f"[so] error kafka: {msg.error()}", flush=True)
            continue
        consume = time.time()
        req = json.loads(msg.value())
        img = tmp / f"{req['event_id']}.png"
        img.write_bytes(base64.b64decode(req["crop_png_b64"]))
        res = engine.predict(img)
        done = time.time()
        img.unlink(missing_ok=True)
        plate = res.normalized or ""
        corr = {"event_id": req["event_id"], "run_id": req["run_id"], "plate": plate,
                "plate_valid": is_valid_plate(plate), "engine": engine.name,
                "latency_ms": round(res.latency_ms, 2), "error": res.error or "",
                "capture_ts": req["capture_ts"], "request_ts": req["request_ts"],
                "consume_ts": iso(consume), "so_done_ts": iso(done)}
        emit = time.time()
        corr["emit_ts"] = iso(emit)
        producer.produce(so["correction_topic"], key=req["event_id"].encode(), value=json.dumps(corr).encode())
        producer.poll(0)
        row = {"run_id": req["run_id"], "event_id": req["event_id"], "camera_id": req["camera_id"],
               "track_id": req["track_id"], "reason": req["reason"], "online_plate": req["online_plate"],
               "online_confidence": req["online_confidence"], "so_raw": res.raw_text, "so_plate": plate,
               "so_valid": corr["plate_valid"], "latency_ms": corr["latency_ms"],
               "attempts": res.extra.get("attempts", ""), "error": corr["error"],
               "capture_ts": req["capture_ts"], "request_ts": req["request_ts"],
               "consume_ts": corr["consume_ts"], "so_done_ts": corr["so_done_ts"],
               "correction_emit_ts": corr["emit_ts"]}
        path = out_dir / f"second_opinion_{req['run_id']}.csv"
        new = not path.exists()
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=COLS)
            if new:
                w.writeheader()
            w.writerow(row)
        n += 1
        print(f"[so] {n}: {req['run_id']} track {req['track_id']} ({req['reason']}) "
              f"{res.latency_ms:.0f} ms{' ERROR' if res.error else ''}", flush=True)
    producer.flush(10)
    consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
