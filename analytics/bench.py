"""Orquestador del benchmark: itera (engine x scale x workload x repeat) y persiste a CSV."""
from __future__ import annotations

import argparse
import csv
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from simulation.utils import load_yaml

from .scales import Scale, load_scales
from .workloads import ALL_WORKLOADS
from .workloads.base import Workload


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark Spark vs PostgreSQL para objetivo 3.")
    p.add_argument("--config", type=Path, default=Path("analytics/config/default.yaml"))
    p.add_argument("--engines", type=str, default="spark,postgres", help="csv: spark, postgres")
    p.add_argument("--scales", type=str, default="s10M,s100M,s1B", help="csv: s10M,s100M,s1B")
    p.add_argument("--workloads", type=str, default="w1,w2,w3,w4,w5", help="csv: w1..w5")
    p.add_argument("--repeats", type=int, default=None)
    p.add_argument("--warmup", type=int, default=None)
    p.add_argument("--param", action="append", default=[], help="key=value (override workload_params)")
    p.add_argument("--out", type=Path, default=None)
    return p.parse_args()


def _csv_list(s: str) -> list[str]:
    return [x.strip() for x in s.split(",") if x.strip()]


def _parse_params(items: list[str], base: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for it in items:
        if "=" not in it:
            raise ValueError(f"--param '{it}' debe ser key=value")
        k, v = it.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def _instantiate(workload_name: str, params: dict[str, Any]) -> Workload:
    cls = ALL_WORKLOADS[workload_name]
    # Inyecta params relevantes segun la convencion del config (w3_plate, w4_window_seconds, w5_*).
    wparams: dict[str, Any] = {}
    if workload_name == "w3":
        wparams["plate"] = params.get("w3_plate")
    elif workload_name == "w4":
        wparams["window_seconds"] = int(params.get("w4_window_seconds", 120))
    elif workload_name in ("w5", "w5sj"):
        wparams["min_support"] = float(params.get("w5_min_support", 0.001))
        wparams["min_confidence"] = float(params.get("w5_min_confidence", 0.5))
        wparams["min_support_abs"] = int(params.get("w5_min_support_abs_sql", 50))
    return cls(wparams)


def _ensure_out(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["engine", "scale", "workload", "repeat", "elapsed_s",
                        "rowcount", "ts_run", "preview", "error"])
    return path


def _append(path: Path, row: list[Any]) -> None:
    with open(path, "a", newline="") as f:
        csv.writer(f).writerow(row)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def run_postgres(cfg: dict, scales: list[Scale], workloads: list[str], params: dict[str, Any],
                 repeats: int, warmup: int, out_csv: Path) -> None:
    from .engines import postgres_engine
    print("[bench] Postgres: abriendo conexion...")
    with postgres_engine.open_connection(cfg) as conn:
        for scale in scales:
            for wname in workloads:
                wl = _instantiate(wname, params)
                # warmup
                for _ in range(warmup):
                    try:
                        postgres_engine.run_workload(conn, wl, scale)
                    except Exception:
                        break
                # repeats
                for r in range(repeats):
                    print(f"[bench] postgres | {scale.name} | {wname} | rep {r+1}/{repeats}")
                    try:
                        elapsed, result = postgres_engine.run_workload(conn, wl, scale)
                        _append(out_csv, ["postgres", scale.name, wname, r, f"{elapsed:.4f}",
                                          result.rowcount, _now_iso(), str(result.preview)[:200], ""])
                        print(f"           elapsed={elapsed:.3f}s rows={result.rowcount}")
                    except Exception as e:
                        traceback.print_exc()
                        _append(out_csv, ["postgres", scale.name, wname, r, "", "", _now_iso(), "",
                                          f"{type(e).__name__}: {e}"])


def run_spark(cfg: dict, scales: list[Scale], workloads: list[str], params: dict[str, Any],
              repeats: int, warmup: int, out_csv: Path) -> None:
    from .engines import spark_engine
    print("[bench] Spark: iniciando SparkSession...")
    with spark_engine.open_spark(cfg) as spark:
        df = spark_engine.load_dataset(spark, Path(cfg["data_dir"]))
        df.createOrReplaceTempView("detections")
        for scale in scales:
            for wname in workloads:
                wl = _instantiate(wname, params)
                for _ in range(warmup):
                    try:
                        spark_engine.run_workload(spark, df, wl, scale)
                    except Exception:
                        break
                for r in range(repeats):
                    print(f"[bench] spark    | {scale.name} | {wname} | rep {r+1}/{repeats}")
                    try:
                        elapsed, result = spark_engine.run_workload(spark, df, wl, scale)
                        _append(out_csv, ["spark", scale.name, wname, r, f"{elapsed:.4f}",
                                          result.rowcount, _now_iso(), str(result.preview)[:200], ""])
                        print(f"           elapsed={elapsed:.3f}s rows={result.rowcount}")
                    except Exception as e:
                        traceback.print_exc()
                        _append(out_csv, ["spark", scale.name, wname, r, "", "", _now_iso(), "",
                                          f"{type(e).__name__}: {e}"])


def main() -> None:
    args = parse_args()
    cfg = load_yaml(args.config)
    engines = _csv_list(args.engines)
    scales = load_scales(cfg, _csv_list(args.scales))
    workloads = _csv_list(args.workloads)
    repeats = args.repeats if args.repeats is not None else int(cfg["bench"]["repeats"])
    warmup = args.warmup if args.warmup is not None else int(cfg["bench"].get("warmup", 1))
    params = _parse_params(args.param, dict(cfg.get("workload_params", {})))

    out_csv = args.out or (Path(cfg["results_dir"]) / "results.csv")
    _ensure_out(out_csv)
    print(f"[bench] engines={engines} scales={[s.name for s in scales]} "
          f"workloads={workloads} repeats={repeats} warmup={warmup}")
    print(f"[bench] out={out_csv}")

    if "spark" in engines:
        run_spark(cfg, scales, workloads, params, repeats, warmup, out_csv)
    if "postgres" in engines:
        run_postgres(cfg, scales, workloads, params, repeats, warmup, out_csv)

    print(f"[bench] Resultados en {out_csv}")


if __name__ == "__main__":
    main()
