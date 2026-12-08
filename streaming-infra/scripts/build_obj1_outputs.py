"""
Genera los datos y figuras de la sección de Resultados y Análisis del
objetivo específico de infraestructura streaming (Kafka + Spark Streaming +
escalado de producers/consumers).

Lee:
    data/results/aggregated_results.csv                       (Experimento C, optimizado)
    data/results/performance_results_{1,2,3}consumers.csv     (Experimento B, baseline)

Escribe:
    output/data/exp_b_baseline.csv
    output/data/exp_c_optimizado.csv
    output/data/comparison_b_vs_c.csv
    output/data/summary_obj1.csv
    output/figures/fig_throughput_vs_rate.png
    output/figures/fig_success_rate.png
    output/figures/fig_lag_vs_rate.png
    output/figures/fig_optimizacion_b_vs_c.png
    output/figures/fig_panel_resumen.png
"""

from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = PROJECT_ROOT / "results" / "raw"
OUTPUT_DIR = PROJECT_ROOT / "results"
DATA_OUT = OUTPUT_DIR
FIG_OUT = OUTPUT_DIR / "figures"

CONSUMER_COLORS = {1: "tab:blue", 2: "tab:orange", 3: "tab:green"}
RATES = [1, 10, 100, 500, 1000, 5000, 10000, 20000, 25000, 50000, 75000]
KEY_RATES = [1000, 10000, 25000, 50000, 75000]

plt.rcParams.update(
    {
        "font.size": 12,
        "axes.titlesize": 14,
        "axes.labelsize": 12,
        "legend.fontsize": 11,
        "xtick.labelsize": 11,
        "ytick.labelsize": 11,
        "figure.dpi": 110,
        "savefig.dpi": 200,
        "savefig.bbox": "tight",
    }
)


def _normalize(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["Success_Rate"] = (
        df["Success_Rate"].astype(str).str.replace("%", "", regex=False).astype(float)
    )
    df["Throughput"] = pd.to_numeric(df["Throughput"], errors="coerce")
    df["Lag"] = pd.to_numeric(df["Lag"], errors="coerce").fillna(0).astype(int)
    df["Rate"] = pd.to_numeric(df["Rate"], errors="coerce").astype(int)
    df["Num_Consumers"] = pd.to_numeric(df["Num_Consumers"], errors="coerce").astype(int)
    return df.drop_duplicates(["Rate", "Num_Consumers"], keep="first")


def load_experiment_b() -> pd.DataFrame:
    frames = []
    for n in (1, 2, 3):
        f = RESULTS_DIR / f"performance_results_{n}consumers.csv"
        df = pd.read_csv(f)
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)
    df = _normalize(df)
    df["Experiment"] = "B (no optimizado)"
    return df.sort_values(["Num_Consumers", "Rate"]).reset_index(drop=True)


def load_experiment_c() -> pd.DataFrame:
    """
    Re-agrega desde performance_results_producer_{1,2,3}.csv en lugar de usar
    aggregated_results.csv directamente: este último tiene 1C a tasas <=50k
    inflado (~+33%) por filas duplicadas en producer_3 (ver docs/EXPERIMENTOS.md sec. 6.3).
    """
    frames = []
    for n in (1, 2, 3):
        f = RESULTS_DIR / f"performance_results_producer_{n}.csv"
        df = pd.read_csv(f)
        df["Success_Rate"] = (
            df["Success_Rate"].astype(str).str.replace("%", "", regex=False).astype(float)
        )
        df["Throughput"] = pd.to_numeric(df["Throughput"], errors="coerce")
        df["Lag"] = pd.to_numeric(df["Lag"], errors="coerce").fillna(0).astype(int)
        df["Rate"] = pd.to_numeric(df["Rate"], errors="coerce").astype(int)
        df["Num_Consumers"] = pd.to_numeric(df["Num_Consumers"], errors="coerce").astype(int)
        df = df.drop_duplicates(
            ["Experiment_ID", "Rate", "Num_Consumers", "Producer_Instance"], keep="first"
        )
        frames.append(df)
    raw = pd.concat(frames, ignore_index=True)
    grouped = (
        raw.groupby(["Experiment_ID", "Rate", "Num_Consumers", "Num_Producers"], as_index=False)
        .agg(
            Generated=("Generated", "sum"),
            Sent=("Sent", "sum"),
            Expected=("Expected", "sum"),
            Throughput=("Throughput", "sum"),
            Lag=("Lag", "sum"),
            Test_Duration=("Test_Duration", "mean"),
            Producers_Reported=("Producer_Instance", "nunique"),
        )
    )
    grouped["Success_Rate"] = np.where(
        grouped["Expected"] > 0,
        grouped["Sent"] / grouped["Expected"] * 100.0,
        100.0,
    )
    grouped["Experiment"] = "C (optimizado)"
    return grouped.sort_values(["Num_Consumers", "Rate"]).reset_index(drop=True)


def build_comparison(exp_b: pd.DataFrame, exp_c: pd.DataFrame) -> pd.DataFrame:
    cols = ["Rate", "Num_Consumers", "Throughput", "Success_Rate", "Lag"]
    b = exp_b[cols].rename(
        columns={"Throughput": "Throughput_B", "Success_Rate": "Success_B", "Lag": "Lag_B"}
    )
    c = exp_c[cols].rename(
        columns={"Throughput": "Throughput_C", "Success_Rate": "Success_C", "Lag": "Lag_C"}
    )
    merged = b.merge(c, on=["Rate", "Num_Consumers"], how="inner")
    merged["Delta_Throughput_pct"] = (
        (merged["Throughput_C"] - merged["Throughput_B"]) / merged["Throughput_B"] * 100.0
    )
    merged["Delta_Throughput_abs"] = merged["Throughput_C"] - merged["Throughput_B"]
    return merged.sort_values(["Num_Consumers", "Rate"]).reset_index(drop=True)


def build_summary(exp_c: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        max_throughput = sub["Throughput"].max()
        max_at = int(sub.loc[sub["Throughput"].idxmax(), "Rate"])
        below_threshold = sub[sub["Success_Rate"] < 95.0]
        sat_rate = int(below_threshold["Rate"].iloc[0]) if len(below_threshold) else None
        thr_75k = float(sub.loc[sub["Rate"] == 75000, "Throughput"].iloc[0])
        sr_75k = float(sub.loc[sub["Rate"] == 75000, "Success_Rate"].iloc[0])
        rows.append(
            {
                "Num_Consumers": int(nc),
                "Num_Producers": 3,
                "Throughput_max_eps": round(max_throughput, 2),
                "Rate_at_max": max_at,
                "Saturation_rate": sat_rate,
                "Throughput_at_75k": round(thr_75k, 2),
                "Success_rate_at_75k_pct": round(sr_75k, 2),
            }
        )
    return pd.DataFrame(rows)


def fig_throughput(exp_c: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(10, 6))
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Throughput"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)} consumer{'s' if nc > 1 else ''}",
            linewidth=2,
        )
    rate_min, rate_max = min(RATES), max(RATES)
    ax.plot(
        [rate_min, rate_max],
        [rate_min, rate_max],
        linestyle="--",
        color="gray",
        alpha=0.6,
        label="Ideal (y=x)",
    )
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Tasa objetivo (eventos/s)")
    ax.set_ylabel("Throughput alcanzado (eventos/s)")
    ax.set_title("Throughput combinado vs. tasa objetivo (3 producers, Exp. C)")
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()
    fig.savefig(FIG_OUT / "fig_throughput_vs_rate.png")
    plt.close(fig)


def fig_success(exp_c: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(10, 6))
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Success_Rate"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)} consumer{'s' if nc > 1 else ''}",
            linewidth=2,
        )
    ax.set_xscale("log")
    ax.set_xlabel("Tasa objetivo (eventos/s)")
    ax.set_ylabel("Tasa de éxito (%)")
    ax.set_title("Tasa de éxito vs. tasa objetivo (3 producers, Exp. C)")
    ax.set_ylim(60, 102)
    ax.axhline(100, linestyle=":", color="gray", alpha=0.6)
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()
    fig.savefig(FIG_OUT / "fig_success_rate.png")
    plt.close(fig)


def fig_lag(exp_c: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(10, 6))
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Lag"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)} consumer{'s' if nc > 1 else ''}",
            linewidth=2,
        )
    ax.set_xscale("log")
    ax.set_yscale("symlog", linthresh=10)
    ax.set_xlabel("Tasa objetivo (eventos/s)")
    ax.set_ylabel("Eventos no enviados (lag)")
    ax.set_title("Lag acumulado vs. tasa objetivo (3 producers, Exp. C)")
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()
    fig.savefig(FIG_OUT / "fig_lag_vs_rate.png")
    plt.close(fig)


def fig_optimizacion(comparison: pd.DataFrame) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.5), sharey=True)
    bar_rates = [50000, 75000]
    width = 0.35
    for ax, rate in zip(axes, bar_rates):
        sub = comparison[comparison["Rate"] == rate].sort_values("Num_Consumers")
        x = np.arange(len(sub))
        b_vals = sub["Throughput_B"].to_numpy()
        c_vals = sub["Throughput_C"].to_numpy()
        bars_b = ax.bar(x - width / 2, b_vals, width, label="Exp. B (no opt.)", color="tab:gray")
        bars_c = ax.bar(x + width / 2, c_vals, width, label="Exp. C (optimizado)", color="teal")
        for bar, v in list(zip(bars_b, b_vals)) + list(zip(bars_c, c_vals)):
            ax.annotate(
                f"{int(round(v)):,}",
                xy=(bar.get_x() + bar.get_width() / 2, v),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                fontsize=9,
            )
        ax.set_xticks(x)
        ax.set_xticklabels([f"{int(n)}C" for n in sub["Num_Consumers"]])
        ax.set_title(f"Tasa objetivo: {rate:,} ev/s")
        ax.set_xlabel("Configuración de consumers (3 producers)")
        ax.grid(True, axis="y", linestyle=":", alpha=0.5)
    axes[0].set_ylabel("Throughput alcanzado (eventos/s)")
    axes[0].legend(loc="upper left")
    fig.suptitle("Efecto de la optimización del producer en régimen saturado")
    fig.savefig(FIG_OUT / "fig_optimizacion_b_vs_c.png")
    plt.close(fig)


def fig_panel_resumen(exp_c: pd.DataFrame, comparison: pd.DataFrame) -> None:
    fig, axes = plt.subplots(2, 2, figsize=(14, 10))

    ax = axes[0, 0]
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Throughput"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)}C",
        )
    ax.plot(RATES, RATES, "--", color="gray", alpha=0.6, label="Ideal")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Tasa objetivo (ev/s)")
    ax.set_ylabel("Throughput (ev/s)")
    ax.set_title("(a) Throughput vs. tasa objetivo")
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()

    ax = axes[0, 1]
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Success_Rate"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)}C",
        )
    ax.set_xscale("log")
    ax.set_xlabel("Tasa objetivo (ev/s)")
    ax.set_ylabel("Tasa de éxito (%)")
    ax.set_title("(b) Tasa de éxito vs. tasa objetivo")
    ax.set_ylim(60, 102)
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()

    ax = axes[1, 0]
    for nc, sub in exp_c.groupby("Num_Consumers"):
        sub = sub.sort_values("Rate")
        ax.plot(
            sub["Rate"],
            sub["Lag"],
            marker="o",
            color=CONSUMER_COLORS[int(nc)],
            label=f"{int(nc)}C",
        )
    ax.set_xscale("log")
    ax.set_yscale("symlog", linthresh=10)
    ax.set_xlabel("Tasa objetivo (ev/s)")
    ax.set_ylabel("Lag (eventos)")
    ax.set_title("(c) Lag acumulado")
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()

    ax = axes[1, 1]
    sub75 = comparison[comparison["Rate"] == 75000].sort_values("Num_Consumers")
    sub50 = comparison[comparison["Rate"] == 50000].sort_values("Num_Consumers")
    x = np.arange(len(sub75))
    width = 0.35
    ax.bar(x - width / 2, sub50["Delta_Throughput_pct"], width, label="50k ev/s", color="tab:purple")
    ax.bar(x + width / 2, sub75["Delta_Throughput_pct"], width, label="75k ev/s", color="tab:olive")
    ax.axhline(0, color="black", linewidth=0.8)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{int(n)}C" for n in sub75["Num_Consumers"]])
    ax.set_xlabel("Configuración (3 producers)")
    ax.set_ylabel("Δ Throughput C vs. B (%)")
    ax.set_title("(d) Mejora porcentual tras optimizar el producer")
    ax.grid(True, axis="y", linestyle=":", alpha=0.5)
    ax.legend()

    fig.suptitle(
        "Resumen de la infraestructura streaming Kafka + Spark (3 producers, 3 particiones)",
        fontsize=15,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    fig.savefig(FIG_OUT / "fig_panel_resumen.png")
    plt.close(fig)


def main() -> None:
    DATA_OUT.mkdir(parents=True, exist_ok=True)
    FIG_OUT.mkdir(parents=True, exist_ok=True)

    exp_b = load_experiment_b()
    exp_c = load_experiment_c()
    comparison = build_comparison(exp_b, exp_c)
    summary = build_summary(exp_c)

    cols_to_keep = [
        "Experiment_ID",
        "Rate",
        "Num_Consumers",
        "Num_Producers",
        "Throughput",
        "Success_Rate",
        "Lag",
        "Generated",
        "Sent",
        "Expected",
        "Test_Duration",
    ]
    exp_b[cols_to_keep].to_csv(DATA_OUT / "exp_b_baseline.csv", index=False)
    exp_c[cols_to_keep].to_csv(DATA_OUT / "exp_c_optimizado.csv", index=False)
    comparison.to_csv(DATA_OUT / "comparison_b_vs_c.csv", index=False)
    summary.to_csv(DATA_OUT / "summary_obj1.csv", index=False)

    fig_throughput(exp_c)
    fig_success(exp_c)
    fig_lag(exp_c)
    fig_optimizacion(comparison)
    fig_panel_resumen(exp_c, comparison)

    print("=== Archivos generados ===")
    for p in sorted(DATA_OUT.glob("*.csv")):
        print(f"  data/  {p.name}")
    for p in sorted(FIG_OUT.glob("*.png")):
        print(f"  fig/   {p.name}")

    print("\n=== Resumen Exp. C (optimizado) ===")
    print(summary.to_string(index=False))

    print("\n=== Comparación B vs C en tasas saturadas ===")
    saturated = comparison[comparison["Rate"].isin([50000, 75000])][
        [
            "Rate",
            "Num_Consumers",
            "Throughput_B",
            "Throughput_C",
            "Delta_Throughput_pct",
        ]
    ]
    print(saturated.to_string(index=False))


if __name__ == "__main__":
    main()
