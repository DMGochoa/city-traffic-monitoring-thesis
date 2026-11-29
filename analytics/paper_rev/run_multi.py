"""Corridas múltiples (10 rondas) de W1-W5 y del control w5sj en tres variantes:
Spark sin poda (configuración del artículo), Spark con poda de particiones y PostgreSQL.

Protocolo por ronda:
- Cada variante abre una sesión nueva (SparkSession o conexión PostgreSQL) y descarta una consulta de
  calentamiento (W1 en s50K).
- El orden de las variantes y el de las celdas (escala x workload) se baraja con una semilla por ronda,
  para que el orden no sesgue los tiempos.
- Una ejecución por celda y ronda: las 10 rondas son las 10 muestras.
- Reanudable: si el proceso se corta, al relanzarlo salta las celdas ya registradas.

Uso (dentro de tesis-spark-client, desde /opt/tesis):
    python3 -m analytics.paper_rev.run_multi                 # 10 rondas completas
    python3 -m analytics.paper_rev.run_multi --smoke         # 1 ronda en s50K -> results/multi_smoke
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import time
import traceback
from pathlib import Path

from . import run_paper_rev as R
from ..scales import load_scales

SCALES = "s50K,s200K,s1M,s2M,s5M,s10M,s15M"
WORKLOADS = "w1,w2,w3,w4,w5,w5sj"
VARIANTS = "spark_noprune,spark_pruned,postgres"
HEADER = ["round", "variant", "order_in_round", "scale", "workload", "elapsed_s", "rowcount", "result_hash",
          "preview", "n_jobs", "n_stages", "n_tasks", "jobs_union_s", "exec_run_s", "exec_cpu_s", "gc_s",
          "input_mb", "shuffle_read_mb", "shuffle_write_mb", "spill_disk_mb", "error", "ts_run"]


def fingerprint(res) -> str:
    return hashlib.sha1(f"{res.rowcount}|{res.preview}".encode()).hexdigest()[:12]


def done_cells(path: Path) -> set:
    if not path.exists():
        return set()
    with open(path, newline="", encoding="utf-8") as f:
        return {(r["round"], r["variant"], r["scale"], r["workload"]) for r in csv.DictReader(f)}


def run_variant(cfg, params, variant, rnd, cells, out, done):
    todo = [(s, w) for s, w in cells if (str(rnd), variant, s.name, w) not in done
            and not (variant == "postgres" and w == "w5sj")]
    if not todo:
        return
    R.log(f"ronda {rnd} | {variant} | {len(todo)} celdas")
    warm = load_scales(cfg, ["s50K"])[0]
    if variant == "postgres":
        from ..engines import postgres_engine
        conn = R.pg_connect(cfg)
        try:
            postgres_engine.run_workload(conn, R.make_workload("w1", params), warm)
            for i, (sc, wname) in enumerate(todo):
                wl = R.make_workload(wname, params)
                try:
                    el, res = postgres_engine.run_workload(conn, wl, sc)
                    out.row(round=rnd, variant=variant, order_in_round=i, scale=sc.name, workload=wname,
                            elapsed_s=round(el, 4), rowcount=res.rowcount, result_hash=fingerprint(res),
                            preview=str(res.preview)[:160], ts_run=R.now())
                    R.log(f"r{rnd} {variant} {sc.name} {wname}: {el:.2f}s")
                except Exception as e:
                    traceback.print_exc()
                    conn.rollback() if not conn.autocommit else None
                    out.row(round=rnd, variant=variant, order_in_round=i, scale=sc.name, workload=wname,
                            error=f"{type(e).__name__}: {e}"[:300], ts_run=R.now())
        finally:
            conn.close()
        return
    pruned = variant == "spark_pruned"
    scope = R.partition_pruned if pruned else R.scoped
    spark = R.build_spark(cfg, f"multi-r{rnd}-{variant}")
    try:
        df = R.load_df(spark, cfg)
        wl0 = R.make_workload("w1", params)
        R.timed_spark(spark, f"warm_r{rnd}_{variant}", lambda: wl0.run_spark(spark, scope(df, warm), warm), 3600)
        for i, (sc, wname) in enumerate(todo):
            wl = R.make_workload(wname, params)
            group = f"m_r{rnd}_{variant}_{sc.name}_{wname}"
            try:
                el, res = R.timed_spark(spark, group, lambda: wl.run_spark(spark, scope(df, sc), sc), 3600)
                m = R.spark_metrics(spark, group)
                out.row(round=rnd, variant=variant, order_in_round=i, scale=sc.name, workload=wname,
                        elapsed_s=round(el, 4), rowcount=res.rowcount, result_hash=fingerprint(res),
                        preview=str(res.preview)[:160], ts_run=R.now(),
                        **{k: m.get(k, "") for k in HEADER if k in m})
                R.log(f"r{rnd} {variant} {sc.name} {wname}: {el:.2f}s")
            except Exception as e:
                traceback.print_exc()
                out.row(round=rnd, variant=variant, order_in_round=i, scale=sc.name, workload=wname,
                        error=f"{type(e).__name__}: {e}"[:300], ts_run=R.now())
    finally:
        try:
            spark.stop()
        except Exception:
            pass


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rounds", type=int, default=10)
    p.add_argument("--scales", default=SCALES)
    p.add_argument("--workloads", default=WORKLOADS)
    p.add_argument("--variants", default=VARIANTS)
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--out", default="analytics/results/multi_runs", help="carpeta de resultados")
    a = p.parse_args()
    if a.smoke:
        R.OUT = Path("analytics/results/multi_smoke")
        a.rounds, a.scales = 1, "s50K"
    else:
        R.OUT = Path(a.out)
    R.OUT.mkdir(parents=True, exist_ok=True)
    cfg = R.load_yaml(R.CFG_PATH)
    params = dict(cfg.get("workload_params", {}))
    (R.OUT / "config_used.json").write_text(json.dumps(
        {"cfg": cfg, "args": vars(a)}, indent=2, default=str), encoding="utf-8")
    scales = load_scales(cfg, a.scales.split(","))
    workloads = a.workloads.split(",")
    variants = a.variants.split(",")
    out = R.CsvOut("multi_runs.csv", HEADER)
    done = done_cells(out.path)
    t0 = time.perf_counter()
    for rnd in range(a.rounds):
        rng = random.Random(1000 + rnd)
        vs = variants[:]
        rng.shuffle(vs)
        for v in vs:
            cells = [(s, w) for s in scales for w in workloads]
            rng.shuffle(cells)
            run_variant(cfg, params, v, rnd, cells, out, done)
        R.log(f"=== FIN RONDA {rnd} ({(time.perf_counter() - t0) / 3600:.2f} h acumuladas) ===")
    (R.OUT / "DONE").write_text(R.now(), encoding="utf-8")
    R.log("TODO TERMINADO")


if __name__ == "__main__":
    main()
