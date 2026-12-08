"""Muestrea recursos durante una corrida: `docker stats` de los contenedores e2e-*
(CPU %, memoria) y `nvidia-smi` (uso de GPU, memoria de GPU). Escribe
results/raw/resources_<run>.csv. Termina cuando aparece results/raw/tmp/stop_<run>
o al cumplirse --max-s. Cada muestra de docker stats tarda ~1-2 s.
"""
import argparse
import csv
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

E2E = Path(__file__).resolve().parents[1]
RAW = E2E / "results" / "raw"


def mem_mib(s: str) -> float:
    v = s.split("/")[0].strip()
    for unit, f in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("GB", 953.67), ("MB", 0.9537), ("kB", 0.000977), ("B", 1 / 1048576)):
        if v.endswith(unit):
            return float(v[: -len(unit)]) * f
    return float("nan")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--max-s", type=float, default=1800)
    a = p.parse_args()
    stop = RAW / "tmp" / f"stop_{a.run_id}"
    stop.parent.mkdir(parents=True, exist_ok=True)
    stop.unlink(missing_ok=True)
    out = RAW / f"resources_{a.run_id}.csv"
    t0 = time.time()
    with open(out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "ts", "t_rel_s", "component", "cpu_pct", "mem_mib", "gpu_util_pct", "gpu_mem_mib"])
        while not stop.exists() and time.time() - t0 < a.max_s:
            ts = time.time()
            iso = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds")
            try:
                g = subprocess.run(["nvidia-smi", "--query-gpu=utilization.gpu,memory.used",
                                    "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=5)
                gu, gm = [x.strip() for x in g.stdout.strip().split(",")[:2]]
                w.writerow([a.run_id, iso, round(ts - t0, 2), "gpu", "", "", gu, gm])
            except Exception:
                pass
            try:
                d = subprocess.run(["docker", "stats", "--no-stream", "--format",
                                    "{{.Name}};{{.CPUPerc}};{{.MemUsage}}"],
                                   capture_output=True, text=True, timeout=10)
                for line in d.stdout.strip().splitlines():
                    name, cpu, mem = line.split(";")
                    if name.startswith("e2e-"):
                        w.writerow([a.run_id, iso, round(ts - t0, 2), name, cpu.strip("%"), round(mem_mib(mem), 1), "", ""])
            except Exception:
                pass
            f.flush()
            time.sleep(max(0.0, 1.0 - (time.time() - ts)))


if __name__ == "__main__":
    main()
