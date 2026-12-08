"""Renombra una corrida ya recolectada en los CSV y archivos de results/ (no en
PostgreSQL ni en el lago, donde conserva su run_id original). Se usó para
conservar como evidencia las corridas previas a la corrección del listener IPv4
de Kafka (ver README, sección Desviaciones).

Uso: python e2e/scripts/rename_run.py f4_rt_r1 pre_f4_rt_r1
"""
import sys
from pathlib import Path

import pandas as pd

E2E = Path(__file__).resolve().parents[1]
RAW = E2E / "results" / "raw"
old, new = sys.argv[1], sys.argv[2]
for csvp in [E2E / "results" / "runs.csv", RAW / "accuracy.csv", RAW / "clock_offsets.csv",
             RAW / "sensor_runs.csv", RAW / "replay_runs.csv", RAW / "replay_population.csv"]:
    if csvp.exists():
        df = pd.read_csv(csvp, keep_default_na=False)
        if "run_id" in df.columns and (df.run_id == old).any():
            df.loc[df.run_id == old, "run_id"] = new
            df.to_csv(csvp, index=False)
            print("csv", csvp.name)
for f in list(RAW.glob(f"*_{old}.csv")) + list(RAW.glob(f"*_{old}_*.csv")):
    nf = f.with_name(f.name.replace(f"_{old}", f"_{new}", 1))
    if nf.name.startswith(("events_", "sensor_")):
        df = pd.read_csv(f, keep_default_na=False)
        if "run_id" in df.columns:
            df["run_id"] = new
        df.to_csv(nf, index=False)
        f.unlink()
    else:
        f.rename(nf)
    print("file", f.name, "->", nf.name)
