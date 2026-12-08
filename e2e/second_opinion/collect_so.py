"""Cierra una corrida con segunda opinión: espera a que las correcciones queden aplicadas
en PostgreSQL (y en Delta), cruza sensor (host), worker OLMoCR (host) y PostgreSQL (VM) y
escribe:

  results/raw/so_events_<run>_anon.csv   una fila por evento, SIN placas (correcto antes/después,
                                         CER, latencias de la corrección); versionable
  results/raw/so_runs.csv                una fila por corrida (agregados); versionable

Exactitud: placa vigente frente a plate-ocr/data/refined/reviewed.csv (27 recortes,
21 legibles), unida por track_id como en collect_run.py. «Antes» = lectura en línea de
EasyOCR (plate_online); «después» = placa vigente en PostgreSQL tras aplicar la regla
(OLMoCR reemplaza solo si devuelve una placa válida). «OLMoCR siempre» = usar la lectura
de OLMoCR en todo recorte derivado, aunque venga vacía (referencia para la cota superior).

Latencia hasta la corrección: corrected_pg_ts (reloj VM) − capture_ts (reloj host) − desfase.

Uso: python e2e/second_opinion/collect_so.py --run-id f4so_t0.6_r1 --threshold 0.6
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

E2E = Path(__file__).resolve().parents[1]
REPO = E2E.parent
RAW = E2E / "results" / "raw"
sys.path.insert(0, str(E2E / "scripts"))
sys.path.insert(0, str(REPO / "plate-ocr" / "src"))
from collect_run import psql, psql_csv, clock_offset, upsert_csv  # noqa: E402
from utils import cer  # noqa: E402

SO_COLS = ["run_id", "so_threshold", "events", "derived", "frac_derived", "derived_invalid", "derived_lowconf",
           "corrections", "applied_pg", "applied_lake", "so_errors", "so_retries", "replaced", "replaced_fixed",
           "replaced_broke", "acc27_before", "acc21_before", "cer27_before", "cer21_before", "acc27_after",
           "acc21_after", "cer27_after", "cer21_after", "acc27_override", "acc21_override", "cer27_override",
           "olmocr_ms_p50", "olmocr_ms_p95", "olmocr_ms_max", "queue_ms_p50", "queue_ms_max",
           "corr_total_ms_p50", "corr_total_ms_p95", "corr_total_ms_max", "online_total_ms_p50",
           "online_total_ms_p95", "online_total_ms_max", "lake_after_pg_ms_p50", "offset_ms", "wait_s"]


def ts(s):
    return pd.to_datetime(s, utc=True, format="ISO8601")


def pct(x, q):
    x = pd.Series(x).dropna()
    return round(float(np.percentile(x, q)), 1) if len(x) else ""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--threshold", type=float, required=True)
    p.add_argument("--timeout", type=float, default=300)
    a = p.parse_args()

    sens = pd.concat([pd.read_csv(f, keep_default_na=False, na_values=[""])
                      for f in sorted(RAW.glob(f"sensor_{a.run_id}_cam*.csv"))], ignore_index=True)
    sens["plate"] = sens["plate"].fillna("")
    derived = int(sens["so_requested"].astype(str).str.lower().eq("true").sum())

    # Espera a que todas las correcciones esperadas estén aplicadas en PG y en Delta.
    t0 = time.time()
    while True:
        r = psql("SELECT count(*), count(applied_pg_ts), count(applied_lake_ts) FROM plate_corrections"
                 f" WHERE run_id = '{a.run_id}'")[0]
        n_c, n_pg, n_lake = map(int, r)
        n_rows = int(psql(f"SELECT count(DISTINCT event_id) FROM detections WHERE run_id = '{a.run_id}'")[0][0])
        if (n_rows >= len(sens) and n_pg >= derived and n_lake >= derived) or time.time() - t0 > a.timeout:
            break
        time.sleep(2)
    wait_s = time.time() - t0

    pg = psql_csv(
        "SELECT d.event_id, d.plate AS pg_plate, d.plate_online, d.plate_source, d.so_plate, d.so_valid,"
        " d.so_latency_ms, d.so_error, d.corrected_pg_ts, d.ingest_ts, d.lake_commit_ts, b.pg_commit_ts,"
        " c.kafka_ts AS corr_kafka_ts, c.applied_pg_ts, c.applied_lake_ts"
        " FROM detections d LEFT JOIN plate_corrections c ON c.event_id = d.event_id"
        " LEFT JOIN e2e_batches b ON b.batch_id = d.batch_id AND b.lake_commit_ts = d.lake_commit_ts"
        f" WHERE d.run_id = '{a.run_id}'").drop_duplicates("event_id")
    for c in ("pg_plate", "plate_online", "so_plate"):
        pg[c] = pg[c].fillna("")
    wfile = RAW / f"second_opinion_{a.run_id}.csv"
    wk = pd.read_csv(wfile, keep_default_na=False, na_values=[""]) if wfile.exists() else pd.DataFrame(
        columns=["event_id", "latency_ms", "attempts", "error", "consume_ts", "request_ts"])
    wk = wk.drop_duplicates("event_id", keep="last")

    m = sens.merge(pg, on="event_id", how="left").merge(
        wk[["event_id", "latency_ms", "attempts", "error", "consume_ts"]].rename(
            columns={"latency_ms": "w_latency_ms", "error": "w_error"}), on="event_id", how="left")
    m["so_requested"] = m["so_requested"].astype(str).str.lower().eq("true")
    m["override_plate"] = np.where(m["so_requested"], m["so_plate"], m["plate"])

    off = clock_offset(sens)
    o = off["offset_ms"] if off["n"] else 0.0
    m["corr_total_ms"] = (ts(m["corrected_pg_ts"]) - ts(m["capture_ts"])).dt.total_seconds() * 1000 - o
    m["online_total_ms"] = (ts(m["pg_commit_ts"]) - ts(m["capture_ts"])).dt.total_seconds() * 1000 - o
    m["queue_ms"] = (ts(m["consume_ts"]) - ts(m["so_request_ts"])).dt.total_seconds() * 1000
    m["lake_after_pg_ms"] = (ts(m["applied_lake_ts"]) - ts(m["applied_pg_ts"])).dt.total_seconds() * 1000

    rev = pd.read_csv(REPO / "plate-ocr" / "data" / "refined" / "reviewed.csv", keep_default_na=False)
    j = rev[["track_id", "ground_truth"]].merge(
        m[["track_id", "event_id", "plate", "pg_plate", "override_plate"]], on="track_id", how="left")
    for c in ("plate", "pg_plate", "override_plate"):
        j[c] = j[c].fillna("")
    leg = j["ground_truth"] != ""
    res = {}
    for tag, col in (("before", "plate"), ("after", "pg_plate"), ("override", "override_plate")):
        ok = j[col] == j["ground_truth"]
        ce = pd.Series([cer(p_, t_) for p_, t_ in zip(j[col], j["ground_truth"])])
        j[f"correct_{tag}"] = ok
        j[f"cer_{tag}"] = ce
        res[f"acc27_{tag}"] = round(ok.mean(), 4)
        res[f"acc21_{tag}"] = round(ok[leg].mean(), 4)
        res[f"cer27_{tag}"] = round(ce.mean(), 4)
        res[f"cer21_{tag}"] = round(ce[leg].mean(), 4)

    rep = m["plate_source"] == "olmocr"
    jj = j.set_index("event_id")
    fixed = broke = 0
    for eid in m.loc[rep, "event_id"]:
        if eid in jj.index:
            fixed += int(jj.loc[eid, "correct_after"] and not jj.loc[eid, "correct_before"])
            broke += int(jj.loc[eid, "correct_before"] and not jj.loc[eid, "correct_after"])

    d = m[m["so_requested"]]
    errs = d["w_error"].fillna("").astype(str).str.len().gt(0)
    retries = pd.to_numeric(d["attempts"], errors="coerce").fillna(1).gt(1)
    row = {
        "run_id": a.run_id, "so_threshold": a.threshold, "events": len(m), "derived": derived,
        "frac_derived": round(derived / len(m), 4) if len(m) else "",
        "derived_invalid": int((d["so_reason"] == "invalid_or_empty").sum()),
        "derived_lowconf": int((d["so_reason"] == "low_conf").sum()), "corrections": n_c,
        "applied_pg": n_pg, "applied_lake": n_lake, "so_errors": int(errs.sum()), "so_retries": int(retries.sum()),
        "replaced": int(rep.sum()), "replaced_fixed": fixed, "replaced_broke": broke,
        **{k: res[k] for k in ("acc27_before", "acc21_before", "cer27_before", "cer21_before", "acc27_after",
                               "acc21_after", "cer27_after", "cer21_after", "acc27_override", "acc21_override",
                               "cer27_override")},
        "olmocr_ms_p50": pct(d["w_latency_ms"], 50), "olmocr_ms_p95": pct(d["w_latency_ms"], 95),
        "olmocr_ms_max": pct(d["w_latency_ms"], 100), "queue_ms_p50": pct(d["queue_ms"], 50),
        "queue_ms_max": pct(d["queue_ms"], 100), "corr_total_ms_p50": pct(d["corr_total_ms"], 50),
        "corr_total_ms_p95": pct(d["corr_total_ms"], 95), "corr_total_ms_max": pct(d["corr_total_ms"], 100),
        "online_total_ms_p50": pct(m["online_total_ms"], 50), "online_total_ms_p95": pct(m["online_total_ms"], 95),
        "online_total_ms_max": pct(m["online_total_ms"], 100),
        "lake_after_pg_ms_p50": pct(d["lake_after_pg_ms"], 50), "offset_ms": round(o, 2), "wait_s": round(wait_s, 1),
    }
    upsert_csv(RAW / "so_runs.csv", row, SO_COLS)

    anon = m[["run_id", "event_id", "camera_id", "track_id", "so_requested", "so_reason", "ocr_confidence",
              "plate_valid", "plate_source", "so_valid", "w_latency_ms", "attempts", "queue_ms", "corr_total_ms",
              "online_total_ms", "lake_after_pg_ms"]].copy()
    anon = anon.merge(j[["event_id", "ground_truth", "correct_before", "correct_after", "correct_override",
                         "cer_before", "cer_after", "cer_override"]].dropna(subset=["event_id"]),
                      on="event_id", how="left")
    anon["truth_legible"] = anon.pop("ground_truth").map(lambda g: None if pd.isna(g) else g != "")
    anon.to_csv(RAW / f"so_events_{a.run_id}_anon.csv", index=False)
    print({k: row[k] for k in ("run_id", "derived", "applied_pg", "applied_lake", "acc27_before", "acc27_after",
                               "acc21_after", "cer27_after", "corr_total_ms_p50", "online_total_ms_p50")})


if __name__ == "__main__":
    main()
