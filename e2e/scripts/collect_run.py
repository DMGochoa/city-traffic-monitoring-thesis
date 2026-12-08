"""Cierra una corrida: espera a que PostgreSQL tenga todos los eventos, cruza las
marcas del sensor/replay (reloj del host) con las de Spark/PostgreSQL (reloj de la
VM de Docker) y escribe los CSV crudos:

  results/raw/events_<run>.csv        una fila por evento (video: todos; replay: muestra 1/k)
                                      columnas del spec, sección 7 (contiene placas -> .gitignore)
  results/raw/events_<run>_anon.csv   igual, placa -> seudónimo HMAC (clave en private/), +
                                      columnas auxiliares; versionable
  results/raw/clock_offsets.csv       desfase VM-host estimado con LogAppendTime de Kafka
  results/raw/replay_population.csv   (replay) percentiles sobre TODAS las filas, vía SQL
  results/raw/accuracy.csv            (video) exactitud de extremo a extremo vs reviewed.csv
  results/runs.csv                    una fila por corrida (columnas del spec)

Uso:
  python e2e/scripts/collect_run.py --run-id f4_rt_r1 --mode realtime --n-cameras 1 [--notes ...]
  python e2e/scripts/collect_run.py --run-id f5b_r1000 --mode replay --target-eps 1000
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import io
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent
RAW = E2E / "results" / "raw"
sys.path.insert(0, str(REPO / "plate-ocr" / "src"))
from utils import cer  # noqa: E402  (plate-ocr/src/utils.py, mismo CER del Objetivo 2)

EVENT_COLS = ["run_id", "event_id", "camera_id", "track_id", "plate", "plate_valid", "capture_ts",
              "ocr_done_ts", "emit_ts", "kafka_ack_ts", "ingest_ts", "lake_commit_ts", "pg_loaded_ts"]
RUN_COLS = ["run_id", "mode", "n_cameras", "target_eps", "duration_s", "frames", "fps_vision",
            "events_emitted", "events_in_kafka", "rows_lake", "rows_pg", "lost", "dup", "p50_total_ms",
            "p95_total_ms", "gpu", "notes"]


# ---------------------------------------------------------------- PostgreSQL
def psql(sql: str) -> list[list[str]]:
    r = subprocess.run(["docker", "exec", "e2e-postgres", "psql", "-U", "tesis", "-d", "e2e", "-At",
                        "-F", "\t", "-c", sql], capture_output=True, text=True, check=True)
    return [line.split("\t") for line in r.stdout.strip().splitlines() if line]


def psql_csv(sql: str) -> pd.DataFrame:
    r = subprocess.run(["docker", "exec", "e2e-postgres", "psql", "-U", "tesis", "-d", "e2e", "-c",
                        f"\\copy ({sql}) TO STDOUT WITH CSV HEADER"], capture_output=True, text=True,
                       check=True)
    return pd.read_csv(io.StringIO(r.stdout))


def psql_stdin(sql: str, data: str) -> None:
    subprocess.run(["docker", "exec", "-i", "e2e-postgres", "psql", "-U", "tesis", "-d", "e2e", "-c", sql],
                   input=data.replace("\r\n", "\n").encode("utf-8"), check=True, capture_output=True)


# ---------------------------------------------------------------- utilidades
def pseudonym(plate: str, key: bytes) -> str:
    if not isinstance(plate, str) or not plate:
        return ""
    return "P" + hmac.new(key, plate.encode(), hashlib.sha256).hexdigest()[:8]


def load_key() -> bytes:
    p = E2E / "private" / "pseudonym.key"
    p.parent.mkdir(parents=True, exist_ok=True)
    if not p.exists():
        p.write_text(secrets.token_hex(32))
    return bytes.fromhex(p.read_text().strip())


def upsert_csv(path: Path, row: dict, cols: list[str], key: str = "run_id") -> None:
    df = pd.read_csv(path) if path.exists() else pd.DataFrame(columns=cols)
    if key in df.columns and len(df):
        mask = df[key].astype(str) == str(row[key])
        if "camera_id" in cols and "camera_id" in row:
            mask &= df["camera_id"].astype(str) == str(row["camera_id"])
        df = df[~mask]
    df = pd.concat([df, pd.DataFrame([row])[cols]], ignore_index=True)
    df.to_csv(path, index=False)


def append_csv(path: Path, row: dict, cols: list[str]) -> None:
    upsert_csv(path, row, cols)


def wait_pg(run_id: str, expected: int, timeout_s: float) -> tuple[int, float]:
    t0 = time.time()
    last, last_change = -1, time.time()
    while True:
        n = int(psql(f"SELECT count(DISTINCT event_id) FROM detections WHERE run_id = '{run_id}'")[0][0])
        if n != last:
            last, last_change = n, time.time()
        if n >= expected or time.time() - t0 > timeout_s or time.time() - last_change > 60:
            return n, time.time() - t0
        time.sleep(2)


def lake_counts() -> pd.DataFrame:
    env = dict(os.environ, MSYS_NO_PATHCONV="1")
    subprocess.run(["docker", "compose", "--profile", "batch", "run", "--rm", "spark-batch",
                    # 8 GB de driver: con ~22 M filas en el lago, 1 GB (por defecto) se queda corto.
                    "/opt/spark/bin/spark-submit", "--driver-memory", "8g", "/e2e/serving/lake_count.py"],
                   cwd=E2E, env=env, check=True, capture_output=True, text=True)
    return pd.read_csv(RAW / "lake_counts.csv")


def clock_offset(df: pd.DataFrame) -> dict:
    """Desfase reloj VM (broker) - reloj host, estilo NTP: broker - (emit+ack)/2."""
    d = df.dropna(subset=["emit_ts", "kafka_ack_ts", "broker_ts"]).copy()
    if d.empty:
        return {"n": 0, "offset_ms": float("nan"), "rtt_min_ms": float("nan"), "rtt_p25_ms": float("nan")}
    e, a, b = (pd.to_datetime(d[c], utc=True, format="ISO8601") for c in ("emit_ts", "kafka_ack_ts", "broker_ts"))
    rtt = (a - e).dt.total_seconds() * 1000
    off = (b - (e + (a - e) / 2)).dt.total_seconds() * 1000
    sel = rtt <= max(rtt.quantile(0.25), rtt.nsmallest(min(5, len(rtt))).max())
    return {"n": int(sel.sum()), "offset_ms": float(off[sel].median()), "rtt_min_ms": float(rtt.min()),
            "rtt_p25_ms": float(rtt.quantile(0.25))}


# ---------------------------------------------------------------- video
def collect_video(a, key) -> dict:
    files = sorted(RAW.glob(f"sensor_{a.run_id}_cam*.csv"))
    if not files:
        sys.exit(f"No hay sensor_{a.run_id}_cam*.csv")
    sens = pd.concat([pd.read_csv(f, keep_default_na=False, na_values=[""]) for f in files], ignore_index=True)
    sens["plate"] = sens["plate"].fillna("")
    sruns = pd.read_csv(RAW / "sensor_runs.csv")
    sruns = sruns[sruns.run_id == a.run_id]
    emitted = len(sens)
    in_kafka = int((sens["broker_ts"].notna() & sens["kafka_error"].isna()).sum())
    n_pg, wait_s = wait_pg(a.run_id, emitted, a.timeout)

    pg = psql_csv(
        "SELECT d.event_id, d.plate AS pg_plate, d.ingest_ts, d.lake_commit_ts, d.kafka_ts, d.batch_id,"
        " b.pg_commit_ts AS pg_loaded_ts, d.pg_row_ts FROM detections d LEFT JOIN e2e_batches b"
        f" ON b.batch_id = d.batch_id AND b.lake_commit_ts = d.lake_commit_ts WHERE d.run_id = '{a.run_id}'")
    rows_pg = len(pg)
    dup = rows_pg - pg.event_id.nunique()
    pg1 = pg.drop_duplicates("event_id")
    m = sens.merge(pg1, on="event_id", how="left")
    lost = int(m["ingest_ts"].isna().sum())

    ev = m[["run_id", "event_id", "camera_id", "track_id", "plate", "plate_valid", "capture_ts", "ocr_done_ts",
            "emit_ts", "kafka_ack_ts", "ingest_ts", "lake_commit_ts", "pg_loaded_ts"]]
    ev.to_csv(RAW / f"events_{a.run_id}.csv", index=False)

    # Exactitud de extremo a extremo: placa que quedó en PostgreSQL vs reviewed.csv.
    rev = pd.read_csv(REPO / "plate-ocr" / "data" / "refined" / "reviewed.csv", keep_default_na=False)
    trk = pd.read_csv(REPO / "plate-ocr" / "data" / "trusted" / "tracks.csv")
    anon_extra = []
    for cam, g in m.groupby("camera_id"):
        g = g.copy()
        g["pg_plate"] = g["pg_plate"].fillna("")
        j = rev.merge(g[["track_id", "pg_plate", "frame_best"]], on="track_id", how="left")
        j = j.merge(trk[["track_id", "frame_best"]].rename(columns={"frame_best": "frame_ref"}), on="track_id")
        j["pg_plate"] = j["pg_plate"].fillna("")          # evento faltante = lectura vacía
        j["correct"] = j["pg_plate"] == j["ground_truth"]
        j["cer"] = [cer(p, t) for p, t in zip(j["pg_plate"], j["ground_truth"])]
        leg = j["ground_truth"] != ""
        upsert_csv(RAW / "accuracy.csv", {
            "run_id": a.run_id, "camera_id": cam, "n_ref": len(j), "n_legible": int(leg.sum()),
            "events_camera": len(g), "matched_tracks": int(j["frame_best"].notna().sum()),
            "same_best_frame": int((j["frame_best"] == j["frame_ref"]).sum()),
            "correct_27": int(j["correct"].sum()), "acc_27": round(j["correct"].mean(), 4),
            "correct_21": int(j.loc[leg, "correct"].sum()), "acc_21": round(j.loc[leg, "correct"].mean(), 4),
            "cer_27": round(j["cer"].mean(), 4), "cer_21": round(j.loc[leg, "cer"].mean(), 4),
        }, ["run_id", "camera_id", "n_ref", "n_legible", "events_camera", "matched_tracks", "same_best_frame",
            "correct_27", "acc_27", "correct_21", "acc_21", "cer_27", "cer_21"])
        jj = j.set_index("track_id")
        for _, r in g.iterrows():
            t = int(r["track_id"])
            anon_extra.append({"event_id": r["event_id"],
                               "in_reference": t in jj.index,
                               "truth_legible": bool(jj.loc[t, "ground_truth"] != "") if t in jj.index else None,
                               "correct": bool(jj.loc[t, "correct"]) if t in jj.index else None,
                               "cer": float(jj.loc[t, "cer"]) if t in jj.index else None})

    anon = ev.copy()
    anon["plate"] = anon["plate"].map(lambda p: pseudonym(p, key))
    extra = m[["event_id", "frame_best", "frame_close", "close_ts", "ocr_latency_ms", "broker_ts", "kafka_ts",
               "batch_id"]]
    anon = anon.merge(extra, on="event_id").merge(pd.DataFrame(anon_extra), on="event_id", how="left")
    anon.to_csv(RAW / f"events_{a.run_id}_anon.csv", index=False)

    off = clock_offset(sens)
    upsert_csv(RAW / "clock_offsets.csv", {"run_id": a.run_id, **off},
               ["run_id", "n", "offset_ms", "rtt_min_ms", "rtt_p25_ms"])

    tot = (pd.to_datetime(ev["pg_loaded_ts"], utc=True, format="ISO8601")
           - pd.to_datetime(ev["capture_ts"], utc=True, format="ISO8601")).dt.total_seconds() * 1000 - off["offset_ms"]
    lk = lake_counts()
    lk = lk[lk.run_id == a.run_id]
    return {
        "run_id": a.run_id, "mode": a.mode, "n_cameras": a.n_cameras, "target_eps": "",
        "duration_s": round(float(sruns["wall_s"].max()), 3), "frames": int(sruns["frames"].sum()),
        "fps_vision": round(float(sruns["fps_vision"].mean()), 2), "events_emitted": emitted,
        "events_in_kafka": in_kafka, "rows_lake": int(lk["rows_lake"].sum()) if len(lk) else 0,
        "rows_pg": rows_pg, "lost": lost, "dup": dup,
        "p50_total_ms": round(float(np.nanpercentile(tot, 50)), 1) if tot.notna().any() else "",
        "p95_total_ms": round(float(np.nanpercentile(tot, 95)), 1) if tot.notna().any() else "",
        "gpu": sruns["gpu"].iloc[0], "notes": (a.notes + f"; espera_pg={wait_s:.0f}s").strip("; "),
    }


# ---------------------------------------------------------------- replay
def collect_replay(a, key) -> dict:
    rr = pd.read_csv(RAW / "replay_runs.csv")
    rr = rr[rr.run_id == a.run_id].iloc[-1]
    emitted = int(rr["events_emitted"])
    n_pg, wait_s = wait_pg(a.run_id, emitted, a.timeout)
    sample = pd.read_csv(RAW / "tmp" / f"replay_{a.run_id}_sample.csv")

    # Población completa (todas las filas) por SQL; reloj VM salvo emit_ts (host).
    q = f"""
      WITH x AS (
        SELECT d.event_id, d.emit_ts, d.ingest_ts, d.lake_commit_ts, b.pg_commit_ts
        FROM detections d JOIN e2e_batches b ON b.batch_id = d.batch_id AND b.lake_commit_ts = d.lake_commit_ts
        WHERE d.run_id = '{a.run_id}')
      SELECT count(*), count(DISTINCT event_id),
        {", ".join(f"percentile_cont({p}) WITHIN GROUP (ORDER BY extract(epoch FROM (pg_commit_ts - emit_ts))*1000)" for p in (0.5, 0.95, 0.99))},
        max(extract(epoch FROM (pg_commit_ts - emit_ts))*1000),
        percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM (ingest_ts - emit_ts))*1000),
        percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM (ingest_ts - emit_ts))*1000),
        percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM (lake_commit_ts - ingest_ts))*1000),
        percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM (lake_commit_ts - ingest_ts))*1000),
        percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM (pg_commit_ts - lake_commit_ts))*1000),
        percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM (pg_commit_ts - lake_commit_ts))*1000),
        min(emit_ts), max(emit_ts), min(ingest_ts), max(pg_commit_ts), count(DISTINCT lake_commit_ts)
      FROM x"""
    r = psql(" ".join(q.split()))[0]
    rows_pg_join = int(r[0])
    rows_pg = int(psql(f"SELECT count(*) FROM detections WHERE run_id = '{a.run_id}'")[0][0])
    distinct_pg = int(psql(f"SELECT count(DISTINCT event_id) FROM detections WHERE run_id = '{a.run_id}'")[0][0])

    # Muestra por evento (1/k): se cruzan sus event_id con PostgreSQL.
    psql_stdin("CREATE TABLE IF NOT EXISTS e2e_sample (run_id text, event_id text);"
               f" DELETE FROM e2e_sample WHERE run_id = '{a.run_id}';", "")
    psql_stdin("\\copy e2e_sample (run_id, event_id) FROM STDIN WITH CSV",
               sample[["run_id", "event_id"]].to_csv(index=False, header=False))
    pg = psql_csv(
        "SELECT d.event_id, d.ingest_ts, d.lake_commit_ts, d.kafka_ts, d.batch_id, b.pg_commit_ts AS pg_loaded_ts"
        " FROM detections d JOIN e2e_sample s ON s.event_id = d.event_id AND s.run_id = d.run_id"
        " LEFT JOIN e2e_batches b ON b.batch_id = d.batch_id AND b.lake_commit_ts = d.lake_commit_ts"
        f" WHERE d.run_id = '{a.run_id}'").drop_duplicates("event_id")
    m = sample.merge(pg, on="event_id", how="left")
    m["track_id"] = ""
    m["plate_valid"] = True
    m["ocr_done_ts"] = ""
    ev = m[EVENT_COLS]
    ev.to_csv(RAW / f"events_{a.run_id}.csv", index=False)
    anon = ev.copy()
    anon["plate"] = anon["plate"].map(lambda p: pseudonym(p, key))
    anon = anon.merge(m[["event_id", "broker_ts", "kafka_ts", "batch_id"]], on="event_id")
    anon.to_csv(RAW / f"events_{a.run_id}_anon.csv", index=False)

    off = clock_offset(sample)
    upsert_csv(RAW / "clock_offsets.csv", {"run_id": a.run_id, **off},
               ["run_id", "n", "offset_ms", "rtt_min_ms", "rtt_p25_ms"])
    o = off["offset_ms"] if off["n"] else 0.0
    f = lambda v: float(v) if v not in ("", None) else float("nan")  # noqa: E731
    first_emit, last_emit = pd.to_datetime(r[12], utc=True), pd.to_datetime(r[13], utc=True)
    first_ing, last_pg = pd.to_datetime(r[14], utc=True), pd.to_datetime(r[15], utc=True)
    span_pg = (last_pg - first_ing).total_seconds()
    upsert_csv(RAW / "replay_population.csv", {
        "run_id": a.run_id, "target_eps": a.target_eps, "achieved_send_eps": rr["achieved_eps"],
        "rows_joined": rows_pg_join, "offset_ms": round(o, 2),
        "p50_total_ms": round(f(r[2]) - o, 1), "p95_total_ms": round(f(r[3]) - o, 1),
        "p99_total_ms": round(f(r[4]) - o, 1), "max_total_ms": round(f(r[5]) - o, 1),
        "p50_ingest_ms": round(f(r[6]) - o, 1), "p95_ingest_ms": round(f(r[7]) - o, 1),
        "p50_lake_ms": round(f(r[8]), 1), "p95_lake_ms": round(f(r[9]), 1),
        "p50_pg_ms": round(f(r[10]), 1), "p95_pg_ms": round(f(r[11]), 1),
        "emit_span_s": round((last_emit - first_emit).total_seconds(), 3),
        "ingest_to_pg_span_s": round(span_pg, 3),
        "sink_eps": round(rows_pg_join / span_pg, 1) if span_pg > 0 else "",
        "n_batches": int(r[16]), "drain_wait_s": round(wait_s, 1),
    }, ["run_id", "target_eps", "achieved_send_eps", "rows_joined", "offset_ms", "p50_total_ms", "p95_total_ms",
        "p99_total_ms", "max_total_ms", "p50_ingest_ms", "p95_ingest_ms", "p50_lake_ms", "p95_lake_ms",
        "p50_pg_ms", "p95_pg_ms", "emit_span_s", "ingest_to_pg_span_s", "sink_eps", "n_batches", "drain_wait_s"])
    lk = lake_counts()
    lk = lk[lk.run_id == a.run_id]
    return {
        "run_id": a.run_id, "mode": "replay", "n_cameras": a.n_cameras, "target_eps": a.target_eps,
        "duration_s": rr["duration_s"], "frames": "", "fps_vision": "", "events_emitted": emitted,
        "events_in_kafka": int(rr["acked_ok"]), "rows_lake": int(lk["rows_lake"].sum()) if len(lk) else 0,
        "rows_pg": rows_pg, "lost": emitted - distinct_pg, "dup": rows_pg - distinct_pg,
        "p50_total_ms": round(f(r[2]) - o, 1), "p95_total_ms": round(f(r[3]) - o, 1), "gpu": "",
        "notes": (a.notes + f"; total=pg_commit-emit (sin vision); espera_pg={wait_s:.0f}s").strip("; "),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--mode", choices=["realtime", "fast", "replay"], required=True)
    p.add_argument("--n-cameras", type=int, default=1)
    p.add_argument("--target-eps", type=float, default=None)
    p.add_argument("--notes", default="")
    p.add_argument("--timeout", type=float, default=600)
    a = p.parse_args()
    key = load_key()
    row = collect_replay(a, key) if a.mode == "replay" else collect_video(a, key)
    upsert_csv(E2E / "results" / "runs.csv", row, RUN_COLS)
    print({k: row[k] for k in ("run_id", "events_emitted", "events_in_kafka", "rows_lake", "rows_pg", "lost",
                               "dup", "p50_total_ms", "p95_total_ms")})


if __name__ == "__main__":
    main()
