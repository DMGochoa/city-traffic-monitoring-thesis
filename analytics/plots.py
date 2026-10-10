"""Lee results.csv y genera graficos de escalabilidad por workload + tabla LaTeX."""
from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib.pyplot as plt

SCALE_SIZE = {"s100K": 1e5, "s500K": 5e5, "s1M": 1e6, "s10M": 1e7, "s50M": 5e7, "s100M": 1e8, "s1B": 1e9}
SCALES_PLOT = ("s100K", "s500K", "s1M", "s10M", "s50M", "s100M", "s1B")


def load_results(path: Path) -> list[dict]:
    with open(path) as f:
        return [r for r in csv.DictReader(f) if r["elapsed_s"]]


def aggregate(rows: list[dict]) -> dict[tuple[str, str, str], float]:
    """Devuelve {(engine, scale, workload) -> mediana elapsed}."""
    bucket: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    for r in rows:
        bucket[(r["engine"], r["scale"], r["workload"])].append(float(r["elapsed_s"]))
    return {k: median(v) for k, v in bucket.items()}


def plot_scalability(agg: dict[tuple[str, str, str], float], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    workloads = sorted({k[2] for k in agg})
    for w in workloads:
        fig, ax = plt.subplots(figsize=(6, 4))
        for engine in ("postgres", "spark"):
            xs, ys = [], []
            for scale in SCALES_PLOT:
                if (engine, scale, w) in agg:
                    xs.append(SCALE_SIZE[scale])
                    ys.append(agg[(engine, scale, w)])
            if xs:
                ax.plot(xs, ys, marker="o", label=engine)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("filas")
        ax.set_ylabel("tiempo (s)")
        ax.set_title(f"Workload {w}")
        ax.grid(True, which="both", linestyle="--", alpha=0.4)
        ax.legend()
        out = out_dir / f"scaling_{w}.png"
        fig.tight_layout()
        fig.savefig(out, dpi=150)
        plt.close(fig)
        print(f"[plots] {out}")


def write_table_tex(agg: dict[tuple[str, str, str], float], out: Path) -> None:
    workloads = sorted({k[2] for k in agg})
    # Solo escalas con datos
    present = {k[1] for k in agg}
    scales = [s for s in SCALES_PLOT if s in present]
    with open(out, "w") as f:
        f.write("\\begin{tabular}{l" + "rr" * len(scales) + "}\n")
        f.write("\\toprule\n")
        f.write("Workload & " + " & ".join(f"\\multicolumn{{2}}{{c}}{{{s}}}" for s in scales) + " \\\\\n")
        f.write(" & " + " & ".join(["pg & spark"] * len(scales)) + " \\\\\n")
        f.write("\\midrule\n")
        for w in workloads:
            row = [w]
            for s in scales:
                pg = agg.get(("postgres", s, w))
                sp = agg.get(("spark", s, w))
                row.append(f"{pg:.2f}" if pg is not None else "-")
                row.append(f"{sp:.2f}" if sp is not None else "-")
            f.write(" & ".join(row) + " \\\\\n")
        f.write("\\bottomrule\n\\end{tabular}\n")
    print(f"[plots] {out}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--results", type=Path, default=Path("analytics/results/results.csv"))
    p.add_argument("--out-dir", type=Path, default=Path("analytics/results/plots"))
    args = p.parse_args()

    rows = load_results(args.results)
    if not rows:
        print(f"[plots] {args.results} vacio o sin filas validas.")
        return
    agg = aggregate(rows)
    plot_scalability(agg, args.out_dir)
    write_table_tex(agg, args.out_dir / "results_table.tex")


if __name__ == "__main__":
    main()
