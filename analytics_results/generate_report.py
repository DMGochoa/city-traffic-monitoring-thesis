#!/usr/bin/env python3
"""Genera las figuras y tablas del paquete de tesis a partir del benchmark.

Lee `analytics/results/results_ladder.csv` (escalera 50K-15M, Postgres vs Spark
cluster) y `analytics_results/data/dataset_stats.json`, y produce:
  - figures/fig01_arquitectura.png      diagrama de bloques del pipeline
  - figures/fig02_scaling_w{1..5}.png   curvas log-log tiempo vs nº filas
  - figures/fig03_overview_grid.png     panel 2x3 con los 5 workloads
  - figures/fig04_w5_convergencia.png   ratio Spark/Postgres vs escala (w5)
  - figures/fig05_spark_floor.png       piso fijo de Spark vs crecimiento de Postgres
  - tables/tabla_comparativa.tex / .md  medianas pg vs spark por escala x workload

Sin dependencias de Spark/Docker: solo matplotlib + numpy + stdlib. Reproducible:
    python analytics_results/generate_report.py
"""
from __future__ import annotations

import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402
import numpy as np  # noqa: E402

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
RESULTS = REPO / "analytics" / "results" / "results_ladder.csv"
FIG = HERE / "figures"
TAB = HERE / "tables"
DATA = HERE / "data"

# Tamaños nominales de cada escala (filas objetivo; ventanas calibradas a ~8.06 M filas/dia).
SCALE_SIZE = {
    "s50K": 5e4, "s100K": 1e5, "s150K": 1.5e5, "s200K": 2e5,
    "s500K": 5e5, "s1M": 1e6, "s10M": 1e7, "s15M": 1.5e7,
}
SCALES = ["s50K", "s100K", "s150K", "s200K", "s500K", "s1M", "s10M", "s15M"]
SCALE_LABEL = {"s50K": "50K", "s100K": "100K", "s150K": "150K", "s200K": "200K",
               "s500K": "500K", "s1M": "1M", "s10M": "10M", "s15M": "15M"}
WORKLOADS = ["w1", "w2", "w3", "w4", "w5"]
WL_TITLE = {
    "w1": "W1 · Reporte horario por cámara",
    "w2": "W2 · Histograma de velocidad",
    "w3": "W3 · Trayectoria de una placa",
    "w4": "W4 · Alerta multi-cámara (ventana)",
    "w5": "W5 · Itemsets frecuentes (rutas)",
}
ENGINE_COLOR = {"postgres": "#2563eb", "spark": "#e25822"}
ENGINE_LABEL = {"postgres": "PostgreSQL", "spark": "Spark (cluster)"}


def load_results(path: Path) -> list[dict]:
    with open(path, newline="") as f:
        return [r for r in csv.DictReader(f) if r.get("elapsed_s")]


def aggregate(rows: list[dict]) -> dict[tuple[str, str, str], float]:
    """{(engine, scale, workload) -> mediana de elapsed_s}. Postgres=mediana de 3 reps, Spark=1 rep."""
    bucket: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    for r in rows:
        bucket[(r["engine"], r["scale"], r["workload"])].append(float(r["elapsed_s"]))
    return {k: median(v) for k, v in bucket.items()}


# --------------------------------------------------------------------------- figuras

def _style_ax(ax, xlabel="nº de detecciones (filas)", ylabel="tiempo (s)"):
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(True, which="both", linestyle="--", alpha=0.35)


def _series(agg, engine, w):
    xs, ys = [], []
    for s in SCALES:
        if (engine, s, w) in agg:
            xs.append(SCALE_SIZE[s])
            ys.append(agg[(engine, s, w)])
    return xs, ys


def fig_scaling_per_workload(agg):
    for w in WORKLOADS:
        fig, ax = plt.subplots(figsize=(6.2, 4.2))
        for eng in ("postgres", "spark"):
            xs, ys = _series(agg, eng, w)
            if xs:
                ax.plot(xs, ys, marker="o", color=ENGINE_COLOR[eng],
                        label=ENGINE_LABEL[eng], linewidth=2, markersize=6)
        _style_ax(ax)
        ax.set_title(WL_TITLE[w])
        ax.legend(frameon=True)
        fig.tight_layout()
        out = FIG / f"fig02_scaling_{w}.png"
        fig.savefig(out, dpi=150)
        plt.close(fig)
        print(f"[fig] {out.name}")


def fig_overview_grid(agg):
    fig, axes = plt.subplots(2, 3, figsize=(15, 8.5))
    axes = axes.flatten()
    for i, w in enumerate(WORKLOADS):
        ax = axes[i]
        for eng in ("postgres", "spark"):
            xs, ys = _series(agg, eng, w)
            if xs:
                ax.plot(xs, ys, marker="o", color=ENGINE_COLOR[eng],
                        label=ENGINE_LABEL[eng], linewidth=2, markersize=5)
        _style_ax(ax)
        ax.set_title(WL_TITLE[w], fontsize=11)
        ax.legend(fontsize=9)
    axes[-1].axis("off")  # 6ta celda vacía
    axes[-1].text(0.5, 0.5,
                  "Escalera de escalabilidad\n50K → 15M detecciones\n\nPostgreSQL (mediana 3 reps)\nvs\nSpark cluster 4 workers (1 rep)",
                  ha="center", va="center", fontsize=12, transform=axes[-1].transAxes,
                  bbox=dict(boxstyle="round", fc="#f1f5f9", ec="#94a3b8"))
    fig.suptitle("Escalabilidad por workload: tiempo de respuesta vs volumen de datos",
                 fontsize=14, y=0.99)
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    out = FIG / "fig03_overview_grid.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[fig] {out.name}")


def fig_w5_convergencia(agg):
    xs, ratios = [], []
    for s in SCALES:
        pg = agg.get(("postgres", s, "w5"))
        sp = agg.get(("spark", s, "w5"))
        if pg and sp:
            xs.append(SCALE_SIZE[s])
            ratios.append(sp / pg)
    fig, ax = plt.subplots(figsize=(7, 4.6))
    ax.plot(xs, ratios, marker="o", color=ENGINE_COLOR["spark"], linewidth=2.2, markersize=7)
    ax.axhline(1.0, color="#16a34a", linestyle="--", linewidth=1.6,
               label="crossover (Spark = Postgres)")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("nº de detecciones (filas)")
    ax.set_ylabel("ratio  Spark ÷ Postgres")
    ax.grid(True, which="both", linestyle="--", alpha=0.35)
    for x, r in zip(xs, ratios):
        ax.annotate(f"{r:.0f}×" if r >= 10 else f"{r:.1f}×",
                    (x, r), textcoords="offset points", xytext=(0, 8),
                    ha="center", fontsize=9)
    ax.set_title("W5 (itemsets frecuentes): la ventaja de Postgres se reduce con la escala")
    ax.legend()
    fig.tight_layout()
    out = FIG / "fig04_w5_convergencia.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[fig] {out.name}")


def fig_spark_floor(agg):
    """Spark plano (overhead fijo) vs Postgres creciente, en w1 (scan+agg) y w5 (pesado)."""
    fig, ax = plt.subplots(figsize=(7.4, 4.6))
    styles = {"w1": ("-", "Reporte W1"), "w5": (":", "Itemsets W5")}
    for w, (ls, lbl) in styles.items():
        for eng in ("postgres", "spark"):
            xs, ys = _series(agg, eng, w)
            if xs:
                ax.plot(xs, ys, marker="o", linestyle=ls, color=ENGINE_COLOR[eng],
                        linewidth=2, markersize=5,
                        label=f"{ENGINE_LABEL[eng]} — {lbl}")
    _style_ax(ax)
    ax.set_title("Piso de overhead fijo de Spark vs escalado de Postgres")
    ax.legend(fontsize=8.5)
    fig.tight_layout()
    out = FIG / "fig05_spark_floor.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[fig] {out.name}")


def fig_arquitectura(stats: dict):
    """Diagrama de bloques del pipeline: simulación → almacenamiento → motores → workloads → comparación."""
    fig, ax = plt.subplots(figsize=(13, 6.6))
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 6.6)
    ax.axis("off")

    def box(x, y, w, h, text, fc, ec):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04,rounding_size=0.12",
                                    fc=fc, ec=ec, linewidth=1.6))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=9.5)

    def arrow(x1, y1, x2, y2):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                    arrowprops=dict(arrowstyle="-|>", lw=1.8, color="#334155"))

    # Colores
    c_sim, e_sim = "#dbeafe", "#2563eb"
    c_sto, e_sto = "#fef3c7", "#d97706"
    c_eng, e_eng = "#dcfce7", "#16a34a"
    c_wl, e_wl = "#f3e8ff", "#9333ea"
    c_cmp, e_cmp = "#fee2e2", "#dc2626"

    fil = stats["filas_totales"] / 1e6
    box(0.3, 2.6, 2.4, 1.4,
        f"SIMULACIÓN\nGrafo OSMnx Pereira\n500 cámaras (centralidad)\n2000–3000 vehículos\ndt=1s · placas CO",
        c_sim, e_sim)
    box(3.2, 2.6, 2.3, 1.4,
        f"ALMACENAMIENTO\nParquet (Hive)\n~{stats['parquet_size_gb']} GB\n{fil:.0f} M filas",
        c_sto, e_sto)
    box(6.0, 4.2, 2.6, 1.3,
        "PostgreSQL\nparticionado por mes\níndices (plate,ts)(cam,ts)(ts)",
        c_eng, e_eng)
    box(6.0, 1.1, 2.6, 1.3,
        "Spark cluster\n4 workers · 16 cores · 48 GB\nlee Parquet directo",
        c_eng, e_eng)
    box(9.1, 2.6, 1.9, 1.4,
        "WORKLOADS\nW1 reportes\nW2 histograma\nW3 detección\nW4 alertas\nW5 itemsets",
        c_wl, e_wl)
    box(11.3, 2.6, 1.5, 1.4,
        "BENCHMARK\nescalera\n50K–15M\nperf_counter\nmediana",
        c_cmp, e_cmp)

    arrow(2.7, 3.3, 3.2, 3.3)
    arrow(5.5, 3.5, 6.0, 4.6)   # parquet -> postgres (vía ETL COPY)
    arrow(5.5, 3.1, 6.0, 1.8)   # parquet -> spark
    ax.text(5.75, 4.05, "ETL\nCOPY", fontsize=7.5, ha="center", color="#d97706")
    arrow(8.6, 4.7, 9.1, 3.7)   # postgres -> workloads
    arrow(8.6, 1.8, 9.1, 2.9)   # spark -> workloads
    arrow(11.0, 3.3, 11.3, 3.3)

    ax.set_title("Arquitectura del experimento: de la simulación a la comparación PostgreSQL vs Spark",
                 fontsize=13, pad=12)
    fig.tight_layout()
    out = FIG / "fig01_arquitectura.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[fig] {out.name}")


# --------------------------------------------------------------------------- tablas

def write_tables(agg):
    def cell(eng, s, w):
        v = agg.get((eng, s, w))
        if v is None:
            return "-"
        return f"{v:.4f}" if v < 1 else f"{v:.1f}"

    # Markdown
    md = ["# Tabla comparativa — tiempo (s) por escala y workload",
          "",
          "Postgres = mediana de 3 repeticiones · Spark = 1 repetición (cluster 4 workers).",
          ""]
    for w in WORKLOADS:
        md.append(f"## {WL_TITLE[w]}")
        md.append("")
        md.append("| Escala | " + " | ".join(SCALE_LABEL[s] for s in SCALES) + " |")
        md.append("|" + "---|" * (len(SCALES) + 1))
        md.append("| PostgreSQL | " + " | ".join(cell("postgres", s, w) for s in SCALES) + " |")
        md.append("| Spark | " + " | ".join(cell("spark", s, w) for s in SCALES) + " |")
        md.append("")
    (TAB / "tabla_comparativa.md").write_text("\n".join(md), encoding="utf-8")
    print("[tab] tabla_comparativa.md")

    # LaTeX
    tex = [
        "% Tabla comparativa Postgres vs Spark (tiempo en segundos).",
        "% Requiere \\usepackage{booktabs} y \\usepackage{multirow}.",
        "\\begin{tabular}{ll" + "r" * len(SCALES) + "}",
        "\\toprule",
        "Workload & Motor & " + " & ".join(SCALE_LABEL[s] for s in SCALES) + " \\\\",
        "\\midrule",
    ]
    for w in WORKLOADS:
        tex.append(f"\\multirow{{2}}{{*}}{{{w.upper()}}} & PostgreSQL & "
                   + " & ".join(cell("postgres", s, w) for s in SCALES) + " \\\\")
        tex.append("  & Spark & " + " & ".join(cell("spark", s, w) for s in SCALES) + " \\\\")
        tex.append("\\addlinespace")
    tex += ["\\bottomrule", "\\end{tabular}"]
    (TAB / "tabla_comparativa.tex").write_text("\n".join(tex), encoding="utf-8")
    print("[tab] tabla_comparativa.tex  (requiere \\usepackage{booktabs,multirow})")


def main():
    rows = load_results(RESULTS)
    if not rows:
        raise SystemExit(f"Sin filas válidas en {RESULTS}")
    agg = aggregate(rows)
    stats = json.loads((DATA / "dataset_stats.json").read_text(encoding="utf-8"))

    FIG.mkdir(parents=True, exist_ok=True)
    TAB.mkdir(parents=True, exist_ok=True)

    fig_arquitectura(stats)
    fig_scaling_per_workload(agg)
    fig_overview_grid(agg)
    fig_w5_convergencia(agg)
    fig_spark_floor(agg)
    write_tables(agg)
    print(f"\n[done] {len(rows)} filas agregadas en {len(agg)} celdas (engine×scale×workload).")


if __name__ == "__main__":
    main()
