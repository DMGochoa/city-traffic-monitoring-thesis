"""F5b — Replay del histórico simulado de Pereira (Objetivo 3) como eventos v2,
publicados a Kafka a una tasa objetivo (ev/s) durante `duration` segundos.

NO son cámaras reales: son detecciones simuladas (placa, cámara, velocidad, tipo)
re-emitidas en orden temporal. Sirven para cargar Kafka -> Spark -> Delta ->
PostgreSQL a tasas crecientes y encontrar el primer cuello de botella.

* capture_ts = timestamp del histórico simulado (así W1-W5 tienen sentido sobre lo
  ingerido); por eso la latencia total del replay se mide desde emit_ts.
* Cada corrida toma un tramo contiguo distinto del histórico (--offset-rows), de
  modo que el lago acumula un intervalo continuo sin duplicar detecciones.
* Productor con el perfil C del Objetivo 1 (batch 128 KB, linger 20 ms, lz4) más
  idempotencia (acks=all).
* Se registran todas las confirmaciones (conteo) y, para 1 de cada k eventos, las
  marcas emit/ack/broker (muestra sistemática).
"""
from __future__ import annotations

import argparse
import csv
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.dataset as ds
import yaml

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="microseconds")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", default=str(E2E / "config" / "e2e.yaml"))
    p.add_argument("--run-id", required=True)
    p.add_argument("--rate", type=float, required=True, help="ev/s objetivo")
    p.add_argument("--duration", type=float, default=60.0)
    p.add_argument("--offset-rows", type=int, default=0, help="Inicio del tramo dentro del histórico")
    p.add_argument("--sample-every", type=int, default=100)
    p.add_argument("--out-dir", default=str(E2E / "results" / "raw"))
    return p.parse_args()


def load_rows(cfg, offset: int, n: int):
    base = REPO / cfg["paths"]["sim_data"] / "year=2026" / "month=05"
    days = ["day=07", "day=08", "day=09"]
    cols = ["timestamp", "camera_id", "plate", "vehicle_id", "node_id", "edge_id", "speed_kmh",
            "vehicle_type", "vehicle_color", "heading_deg"]
    out, skipped = [], 0
    for d in days:
        tb = ds.dataset(str(base / d), format="parquet", partitioning="hive").to_table(columns=cols)
        tb = tb.take(pc.sort_indices(tb, sort_keys=[("timestamp", "ascending")]))
        if skipped + tb.num_rows <= offset:
            skipped += tb.num_rows
            continue
        start = max(0, offset - skipped)
        need = n - sum(t.num_rows for t in out)
        out.append(tb.slice(start, need))
        skipped += tb.num_rows
        if sum(t.num_rows for t in out) >= n:
            break
    rows = []
    for t in out:
        rows.extend(t.to_pylist())
    return rows[:n]


def main():
    a = parse_args()
    cfg = yaml.safe_load(open(a.config, encoding="utf-8"))
    n = int(a.rate * a.duration)
    t_load = time.time()
    rows = load_rows(cfg, a.offset_rows, n)
    n = len(rows)
    # Pre-serialización (fuera del reloj): JSON partido en prefijo + emit_ts + sufijo.
    msgs = []
    sample_meta = {}
    for k, r in enumerate(rows):
        eid = str(uuid.uuid4())
        ev = {"event_id": eid, "run_id": a.run_id, "source": "sim_replay", "camera_id": int(r["camera_id"]),
              "track_id": None, "plate": r["plate"], "plate_valid": True, "ocr_engine": None,
              "ocr_confidence": None, "det_confidence": None, "bbox": None,
              "capture_ts": r["timestamp"].isoformat(timespec="microseconds"),
              "latitude": None, "longitude": None, "vehicle_id": int(r["vehicle_id"]),
              "node_id": int(r["node_id"]) if r["node_id"] is not None else None, "edge_id": r["edge_id"],
              "speed_kmh": float(r["speed_kmh"]), "vehicle_type": r["vehicle_type"],
              "vehicle_color": r["vehicle_color"], "heading_deg": float(r["heading_deg"]),
              "emit_ts": "@@"}
        s = json.dumps(ev)
        pre, suf = s.split('"@@"')
        msgs.append((pre.encode() + b'"', b'"' + suf.encode(), str(ev["camera_id"]).encode()))
        if k % a.sample_every == 0:
            sample_meta[k] = {"run_id": a.run_id, "event_id": eid, "camera_id": ev["camera_id"],
                              "plate": r["plate"], "capture_ts": ev["capture_ts"]}
    del rows
    print(f"[replay {a.run_id}] {n} eventos preparados en {time.time() - t_load:.1f} s; "
          f"objetivo {a.rate:.0f} ev/s x {a.duration:.0f} s", flush=True)

    from confluent_kafka import Producer
    pconf = {"bootstrap.servers": cfg["kafka"]["bootstrap"]}
    pconf.update(cfg["kafka"]["replay_producer"])
    producer = Producer(pconf)
    topic = cfg["kafka"]["topic"]
    stats = {"ok": 0, "err": 0}

    def count_cb(err, msg):
        if err is None:
            stats["ok"] += 1
        else:
            stats["err"] += 1

    def make_sample_cb(meta):
        def cb(err, msg):
            meta["kafka_ack_ts"] = iso(time.time())
            if err is None:
                stats["ok"] += 1
                meta["broker_ts"] = iso(msg.timestamp()[1] / 1000.0)
            else:
                stats["err"] += 1
                meta["kafka_error"] = str(err)
        return cb

    # Conexión e ID de idempotencia antes del reloj.
    producer.list_topics(topic, timeout=10)
    t0 = time.time()
    sent = 0
    max_behind = 0
    while sent < n:
        now = time.time()
        due = min(n, int((now - t0) * a.rate) + 1)
        if due - sent > max_behind:
            max_behind = due - sent
        if sent >= due:
            producer.poll(0)
            time.sleep(0.0005)
            continue
        emit = iso(time.time()).encode()
        while sent < due:
            pre, suf, key = msgs[sent]
            meta = sample_meta.get(sent)
            cb = make_sample_cb(meta) if meta is not None else count_cb
            if meta is not None:
                meta["emit_ts"] = emit.decode()
            try:
                producer.produce(topic, key=key, value=pre + emit + suf, on_delivery=cb)
            except BufferError:
                producer.poll(0.05)
                continue
            sent += 1
            if sent % 2000 == 0:
                producer.poll(0)
                emit = iso(time.time()).encode()
        producer.poll(0)
    t_sent = time.time()
    producer.flush(120)
    t_flush = time.time()
    send_s = t_sent - t0
    achieved = n / send_s if send_s > 0 else float("nan")
    print(f"[replay {a.run_id}] enviados {n} en {send_s:.2f} s ({achieved:.0f} ev/s); "
          f"ack ok={stats['ok']} err={stats['err']}; flush {t_flush - t_sent:.2f} s", flush=True)

    out = Path(a.out_dir)
    (out / "tmp").mkdir(parents=True, exist_ok=True)
    runs = out / "replay_runs.csv"
    new = not runs.exists()
    with open(runs, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["run_id", "target_eps", "duration_s", "offset_rows", "events_emitted", "send_s",
                        "achieved_eps", "acked_ok", "acked_err", "flush_s", "max_backlog_msgs", "t0",
                        "sample_every"])
        w.writerow([a.run_id, a.rate, a.duration, a.offset_rows, n, round(send_s, 3), round(achieved, 1),
                    stats["ok"], stats["err"], round(t_flush - t_sent, 3), max_behind, iso(t0), a.sample_every])
    with open(out / "tmp" / f"replay_{a.run_id}_sample.csv", "w", newline="", encoding="utf-8") as f:
        cols = ["run_id", "event_id", "camera_id", "plate", "capture_ts", "emit_ts", "kafka_ack_ts",
                "broker_ts", "kafka_error"]
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for k in sorted(sample_meta):
            w.writerow({c: sample_meta[k].get(c, "") for c in cols})


if __name__ == "__main__":
    main()
