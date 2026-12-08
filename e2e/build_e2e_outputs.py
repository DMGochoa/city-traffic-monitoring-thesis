"""F6 — Regenera TODAS las tablas (.tex, booktabs) y figuras (SVG) del prototipo de
extremo a extremo a partir de los CSV crudos versionados (sin placas):

  results/runs.csv, results/queries.csv
  results/raw/events_<run>_anon.csv, accuracy.csv, clock_offsets.csv,
  results/raw/sensor_runs.csv, replay_runs.csv, replay_population.csv,
  results/raw/resources_<run>.csv, results/raw/f1_check_<run>.csv, f3_acceptance.csv

La línea base del Objetivo 2 (EasyOCR por lotes) se recalcula aquí desde
plate-ocr/data/refined/{predictions,reviewed}.csv con el mismo CER de plate-ocr.

Relojes: sensor y replay usan el reloj del host (Windows); Kafka, Spark y
PostgreSQL el de la VM de Docker. Las diferencias entre relojes (emit -> ingest y
capture -> pg) se corrigen restando el desfase estimado por corrida
(clock_offsets.csv, método NTP con el LogAppendTime del broker).

Uso: python e2e/build_e2e_outputs.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

E2E = Path(__file__).resolve().parent
REPO = E2E.parent
RES = E2E / "results"
RAW = RES / "raw"
TAB = RES / "tables"
FIG = RES / "figures"
sys.path.insert(0, str(REPO / "plate-ocr" / "src"))
from utils import cer  # noqa: E402

# Paleta categórica de referencia (orden fijo; skill dataviz, modo claro).
C1, C2, C3 = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "svg.fonttype": "none", "font.family": "DejaVu Sans", "font.size": 9,
    "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.6, "legend.frameon": False,
})

# Serie medida con el código actual (segunda opinión desactivada) y su sesión de Spark.
# Las series anteriores (sin prefijo y pre_) siguen en los CSV crudos, pero no entran en
# las tablas ni en las figuras de results/ (ver README, §7).
CUR = "act_"
SESSION = "act"
F4_RUNS = lambda runs: sorted(r for r in runs.run_id if str(r).startswith(CUR + "f4_rt_"))  # noqa: E731


def ts(s):
    return pd.to_datetime(s, utc=True, format="ISO8601")


def ms(a, b):
    return (ts(a) - ts(b)).dt.total_seconds() * 1000


def fmt(v, nd=0):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "--"
    return f"{v:,.{nd}f}".replace(",", "\\,")


def write_tex(name, caption_short, caption, label, colspec, header, body, note=None):
    lines = [
        "% Generado por e2e/build_e2e_outputs.py a partir de los CSV de e2e/results. No editar a mano.",
        "\\begin{table}[htbp]", "\\centering", "\\small",
        f"\\caption[{caption_short}]{{{caption}}}", f"\\label{{{label}}}",
        f"\\begin{{tabular}}{{{colspec}}}", "\\toprule", header + " \\\\", "\\midrule",
        *[r + " \\\\" for r in body], "\\bottomrule", "\\end{tabular}",
    ]
    if note:
        lines += ["\\par\\smallskip", f"\\parbox{{0.95\\linewidth}}{{\\footnotesize {note}}}"]
    lines.append("\\end{table}")
    (TAB / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert len(caption_short) <= 49, caption_short


def save(fig, name):
    """Guarda la figura en SVG; si E2E_PREVIEW_DIR está definido, también un PNG de revisión."""
    import os
    fig.savefig(FIG / f"{name}.svg")
    prev = os.environ.get("E2E_PREVIEW_DIR")
    if prev:
        fig.savefig(Path(prev) / f"{name}.png", dpi=110)


def offsets():
    return pd.read_csv(RAW / "clock_offsets.csv").set_index("run_id")["offset_ms"].fillna(0.0).to_dict()


# ------------------------------------------------------------------ F4
def f4_stage_frame(runs):
    off = offsets()
    frames = []
    for r in F4_RUNS(runs):
        e = pd.read_csv(RAW / f"events_{r}_anon.csv")
        o = off.get(r, 0.0)
        frames.append(pd.DataFrame({
            "run_id": r,
            "Espera de cierre del track": ms(e.close_ts, e.capture_ts),
            "OCR (cola + EasyOCR)": ms(e.ocr_done_ts, e.close_ts),
            "Visión total (ocr_done - capture)": ms(e.ocr_done_ts, e.capture_ts),
            "Envío a Kafka (ack - emit)": ms(e.kafka_ack_ts, e.emit_ts),
            "Mensajería + Spark (ingest - emit)": ms(e.ingest_ts, e.emit_ts) - o,
            "Persistencia Delta (lake - ingest)": ms(e.lake_commit_ts, e.ingest_ts),
            "Servicio PostgreSQL (pg - lake)": ms(e.pg_loaded_ts, e.lake_commit_ts),
            "Total (pg_loaded - capture)": ms(e.pg_loaded_ts, e.capture_ts) - o,
        }))
    return pd.concat(frames, ignore_index=True)


def table_f4_latency(st):
    cols = [c for c in st.columns if c != "run_id"]
    body = []
    for c in cols:
        v = st[c].dropna()
        name = c.split(" (")[0] if not c.startswith(("Visión", "Total")) else c.split(" (")[0]
        indent = "\\quad " if c.startswith(("Espera", "OCR")) else ""
        bold = c.startswith("Total")
        cells = [fmt(v.median()), fmt(v.quantile(0.95)), fmt(v.max())]
        if bold:
            cells = [f"\\textbf{{{x}}}" for x in cells]
            name = f"\\textbf{{{name}}}"
        body.append(f"{indent}{name} & {' & '.join(cells)}")
    n_ev = len(st)
    n_runs = st.run_id.nunique()
    write_tex("tab_e2e_latencias_f4.tex", "Latencia por etapa del prototipo (video real)",
              f"Latencia por etapa del prototipo de extremo a extremo con video real (una cámara, reproducción a "
              f"30 fps; {n_runs} corridas, {n_ev} eventos). Valores en milisegundos.",
              "tab:e2e_latencias", "lrrr", "\\textbf{Etapa} & \\textbf{Mediana} & \\textbf{p95} & \\textbf{Máx.}",
              body,
              note="La visión incluye la espera hasta que el track se cierra (30 cuadros sin verse) y el tiempo que "
                   "el vehículo sigue en escena después del mejor cuadro. Las etapas que cruzan del reloj del host "
                   "al de la VM de Docker se corrigen con el desfase estimado por corrida.")


def table_accuracy():
    acc = pd.read_csv(RAW / "accuracy.csv")
    acc = acc[acc.run_id.astype(str).str.startswith(CUR + "f4_rt_")]
    rev = pd.read_csv(REPO / "plate-ocr/data/refined/reviewed.csv", keep_default_na=False)
    pr = pd.read_csv(REPO / "plate-ocr/data/refined/predictions.csv", keep_default_na=False)
    pr = pr[pr.engine == "easyocr"][["crop_path", "normalized"]]
    b = rev.merge(pr, on="crop_path", how="left").fillna({"normalized": ""})
    b["ok"] = b.normalized == b.ground_truth
    b["cer"] = [cer(p, t) for p, t in zip(b.normalized, b.ground_truth)]
    leg = b.ground_truth != ""
    body = [f"EasyOCR por lotes (Objetivo 2) & {int(b.ok.sum())}/{len(b)} & {b.ok.mean():.3f} & "
            f"{int(b.loc[leg, 'ok'].sum())}/{int(leg.sum())} & {b.loc[leg, 'ok'].mean():.3f} & {b.cer.mean():.3f}"]
    for _, r in acc.sort_values("run_id").iterrows():
        rid = r.run_id.replace(CUR + "f4_rt_r", "Prototipo, corrida ")
        body.append(f"{rid} & {r.correct_27}/{r.n_ref} & {r.acc_27:.3f} & {r.correct_21}/{r.n_legible} & "
                    f"{r.acc_21:.3f} & {r.cer_27:.3f}")
    write_tex("tab_e2e_exactitud.tex", "Exactitud de extremo a extremo frente al Obj. 2",
              "Exactitud de extremo a extremo: placa almacenada en PostgreSQL frente a la verdad de referencia "
              "revisada (27 recortes, 21 legibles), comparada con EasyOCR evaluado por lotes en el Objetivo 2.",
              "tab:e2e_exactitud", "lrrrrr",
              "\\textbf{Configuración} & \\textbf{Aciertos} & \\textbf{Exact. (27)} & \\textbf{Aciertos leg.} & "
              "\\textbf{Exact. (21)} & \\textbf{CER}", body)
    return b, acc


def table_counts(runs):
    sel = runs[runs.run_id.astype(str).str.match(rf"^{CUR}(f2_|f4_|f5a_|f5b_)")].copy()
    body = []
    for _, r in sel.iterrows():
        base = str(r.run_id)[len(CUR):]
        src = "video real" if r["mode"] in ("realtime", "fast") and base.startswith(("f2", "f4")) else (
            "video, cámaras simuladas" if base.startswith("f5a") else "replay simulado")
        rid = str(r.run_id).replace("_", "\\_")
        body.append(f"{rid} & {src} & {fmt(r.events_emitted)} & {fmt(r.events_in_kafka)} & "
                    f"{fmt(r.rows_lake)} & {fmt(r.rows_pg)} & {fmt(r.lost)} & {fmt(r.dup)}")
    write_tex("tab_e2e_conteos.tex", "Eventos emitidos frente a escritos por corrida",
              "Eventos emitidos por el sensor o el replay, confirmados por Kafka, escritos en el lago Delta y "
              "cargados en PostgreSQL, con pérdidas y duplicados por corrida.",
              "tab:e2e_conteos", "llrrrrrr",
              "\\textbf{Corrida} & \\textbf{Origen} & \\textbf{Emitidos} & \\textbf{Kafka} & \\textbf{Delta} & "
              "\\textbf{PostgreSQL} & \\textbf{Perd.} & \\textbf{Dup.}", body)


def fig_f4(st):
    cols = [c for c in st.columns if c != "run_id"]
    labels = [c.split(" (")[0] for c in cols]
    fig, ax = plt.subplots(figsize=(6.3, 3.4))
    rng = np.random.default_rng(0)
    for i, c in enumerate(cols):
        v = st[c].dropna().clip(lower=0.5)
        y = len(cols) - 1 - i
        ax.scatter(v, y + rng.uniform(-0.18, 0.18, len(v)), s=10, color=C1, alpha=0.45, linewidths=0)
        ax.plot([v.median()] * 2, [y - 0.3, y + 0.3], color=INK, lw=2)
        ax.plot([v.quantile(0.95)] * 2, [y - 0.22, y + 0.22], color=C2, lw=2)
    ax.set_yticks(range(len(cols)))
    ax.set_yticklabels(labels[::-1])
    ax.set_xscale("log")
    ax.set_xlabel("Latencia (ms, escala logarítmica)")
    ax.grid(axis="y", visible=False)
    ax.plot([], [], color=INK, lw=2, label="Mediana")
    ax.plot([], [], color=C2, lw=2, label="p95")
    ax.scatter([], [], s=10, color=C1, label="Evento")
    ax.legend(loc="lower right", fontsize=8)
    fig.tight_layout()
    save(fig, "fig_e2e_latencias_f4")
    plt.close(fig)


# ------------------------------------------------------------------ F5a
def f5a(runs):
    sel = runs[runs.run_id.astype(str).str.startswith(CUR + "f5a_")].copy()
    if sel.empty:
        return None
    sr = pd.read_csv(RAW / "sensor_runs.csv")
    off = offsets()
    rows = []
    for _, r in sel.sort_values("n_cameras").iterrows():
        s = sr[sr.run_id == r.run_id]
        e = pd.read_csv(RAW / f"events_{r.run_id}_anon.csv")
        tot = ms(e.pg_loaded_ts, e.capture_ts) - off.get(r.run_id, 0.0)
        vis = ms(e.ocr_done_ts, e.capture_ts)
        ocr = ms(e.ocr_done_ts, e.close_ts)
        gpu = np.nan
        rp = RAW / f"resources_{r.run_id}.csv"
        if rp.exists():
            res = pd.read_csv(rp)
            g = res[res.component == "gpu"].gpu_util_pct.dropna()
            gpu = g[g > 0].mean() if (g > 0).any() else np.nan
        acc = pd.read_csv(RAW / "accuracy.csv")
        acc = acc[acc.run_id == r.run_id]
        rows.append({"run_id": r.run_id, "n": int(r.n_cameras), "fps_min": s.fps_vision.min(),
                     "fps_mean": s.fps_vision.mean(), "lag_p95": s.lag_ms_p95.max(), "lag_max": s.lag_ms_max.max(),
                     "infer_mean": s.infer_ms_mean.mean(), "events": int(r.events_emitted),
                     "lost": r.lost, "dup": r.dup, "p50": tot.median(), "p95": tot.quantile(0.95),
                     "max": tot.max(), "vis_p50": vis.median(), "ocr_p50": ocr.median(), "ocr_p95": ocr.quantile(0.95),
                     "gpu": gpu, "acc27_min": acc.acc_27.min() if len(acc) else np.nan,
                     "acc27_max": acc.acc_27.max() if len(acc) else np.nan})
    d = pd.DataFrame(rows)
    d.to_csv(RES / "tables" / "f5a_summary.csv", index=False)
    body = [f"{r.n} & {fmt(r.fps_min, 1)} & {fmt(r.infer_mean, 1)} & {fmt(r.lag_p95)} & {fmt(r.lag_max)} & "
            f"{fmt(r.ocr_p50)} & {fmt(r.p50)} & {fmt(r.p95)} & {fmt(r.gpu)} & {fmt(r.events)} & {fmt(r.lost)}/{fmt(r.dup)}"
            for r in d.itertuples()]
    write_tex("tab_e2e_escala_video.tex", "Escala con N cámaras simuladas en una GPU",
              "Escala del sensor de borde con N cámaras SIMULADAS (el mismo video con camera\\_id distinto y "
              "desfase de 2 s) compartiendo una GPU. Latencias en milisegundos; fps mínimo entre cámaras.",
              "tab:e2e_escala_video", "rrrrrrrrrrr",
              "\\textbf{N} & \\textbf{fps} & \\textbf{Infer.} & \\textbf{Atraso p95} & \\textbf{Atraso máx.} & "
              "\\textbf{OCR p50} & \\textbf{Total p50} & \\textbf{Total p95} & \\textbf{GPU \\%} & "
              "\\textbf{Eventos} & \\textbf{Perd./Dup.}", body,
              note="Atraso: retraso del procesamiento respecto del instante nominal de captura de cada cuadro "
                   "(no se descartan cuadros). Infer.: tiempo medio de YOLOv8m + ByteTrack por cuadro. "
                   "GPU \\%: uso medio de la GPU durante la corrida (muestras con uso > 0).")
    fig, axs = plt.subplots(1, 2, figsize=(6.3, 2.7))
    axs[0].plot(d.n, d.fps_min, marker="o", ms=5, color=C1, lw=2, label="fps mínimo por cámara")
    axs[0].axhline(30, color=INK2, lw=1, ls="--")
    axs[0].text(d.n.max(), 30.5, "30 fps del video", ha="right", va="bottom", color=INK2, fontsize=8)
    axs[0].set_xlabel("Cámaras simuladas en una GPU")
    axs[0].set_ylabel("Cuadros por segundo")
    axs[0].set_ylim(0, max(35, d.fps_min.max() * 1.15))
    axs[0].set_xticks(d.n)
    axs[1].plot(d.n, d.p50 / 1000, marker="o", ms=5, color=C1, lw=2, label="Mediana")
    axs[1].plot(d.n, d.p95 / 1000, marker="s", ms=5, color=C2, lw=2, label="p95")
    axs[1].set_xlabel("Cámaras simuladas en una GPU")
    axs[1].set_ylabel("Latencia total (s)")
    axs[1].set_xticks(d.n)
    axs[1].set_ylim(bottom=0)
    axs[1].legend(fontsize=8)
    axs[0].set_title("a) Ritmo del sensor", fontsize=9, loc="left")
    axs[1].set_title("b) Latencia captura → PostgreSQL", fontsize=9, loc="left")
    fig.tight_layout()
    save(fig, "fig_e2e_escala_video")
    plt.close(fig)
    return d


# ------------------------------------------------------------------ F5b
def f5b(runs):
    p = RAW / "replay_population.csv"
    if not p.exists():
        return None
    pop = pd.read_csv(p)
    pop = pop[pop.run_id.astype(str).str.startswith(CUR + "f5b_")].drop_duplicates("run_id", keep="last")
    if pop.empty:
        return None
    rr = runs.drop_duplicates("run_id", keep="last").set_index("run_id")
    rep = pd.read_csv(RAW / "replay_runs.csv").drop_duplicates("run_id", keep="last").set_index("run_id")
    # Tasa confirmada por Kafka: eventos / (envío + vaciado de la cola del productor).
    pop["acked_eps"] = [rep.loc[r, "events_emitted"] / (rep.loc[r, "send_s"] + rep.loc[r, "flush_s"])
                        for r in pop.run_id]
    pop["rep"] = ["b" if str(r).endswith("_b") else "a" for r in pop.run_id]
    pop = pop.sort_values(["target_eps", "rep"]).reset_index(drop=True)
    # Duración de las fases del microlote (lectura Kafka + parseo + dedup + Delta; JDBC) en lotes grandes.
    b = pd.read_csv(RAW / f"batches_{SESSION}.csv")
    big = b[b.n_rows > 20000]
    rps_delta = (big.n_rows / big.delta_ms * 1000).median()
    rps_jdbc = (big.n_rows / big.jdbc_ms * 1000).median()
    rps_both = (big.n_rows / (big.delta_ms + big.jdbc_ms) * 1000).median()
    pd.DataFrame([{"batches_gt_20k": len(big), "median_rows_per_s_read_dedup_delta": rps_delta,
                   "median_rows_per_s_jdbc": rps_jdbc, "median_rows_per_s_batch": rps_both,
                   "share_delta_phase": (big.delta_ms / (big.delta_ms + big.jdbc_ms)).median()}]
                 ).to_csv(TAB / "f5b_batch_phases.csv", index=False)
    body = []
    for r in pop.itertuples():
        x = rr.loc[r.run_id]
        tag = "" if r.rep == "a" else " (serie b)"
        body.append(f"{fmt(r.target_eps)}{tag} & {fmt(r.acked_eps)} & {fmt(r.sink_eps)} & {fmt(r.p50_total_ms)} & "
                    f"{fmt(r.p95_total_ms)} & {fmt(r.max_total_ms)} & {fmt(r.p50_lake_ms)} & {fmt(r.p50_pg_ms)} & "
                    f"{fmt(r.n_batches)} & {fmt(x.lost)}/{fmt(x.dup)}")
    write_tex("tab_e2e_escala_replay.tex", "Escala con replay del histórico simulado",
              "Escala de la capa de mensajería, velocidad y servicio con replay del histórico SIMULADO de Pereira "
              "a tasas crecientes (60 s por tasa). Tasas en eventos/s; latencias en milisegundos sobre todas las "
              "filas de cada corrida.",
              "tab:e2e_escala_replay", "rrrrrrrrrr",
              "\\textbf{Objetivo} & \\textbf{Kafka} & \\textbf{Escrita} & \\textbf{p50} & \\textbf{p95} & "
              "\\textbf{Máx.} & \\textbf{Lote p50} & \\textbf{JDBC p50} & \\textbf{Lotes} & \\textbf{Perd./Dup.}", body,
              note="Latencia total = confirmación en PostgreSQL menos emisión (el replay no tiene etapa de visión). "
                   "Kafka: eventos confirmados por el broker divididos por el tiempo de envío más el vaciado de la "
                   "cola del productor. Escrita: filas cargadas en PostgreSQL divididas por el intervalo entre el "
                   "primer microlote y la última confirmación. Lote p50: lectura de Kafka, parseo, deduplicación y "
                   "escritura Delta del microlote; JDBC p50: carga del microlote en PostgreSQL (medianas por evento).")
    fig, axs = plt.subplots(1, 2, figsize=(6.3, 2.8))
    a = pop[pop.rep == "a"]
    bb = pop[pop.rep == "b"]
    lim = [pop.target_eps.min() * 0.8, pop.target_eps.max() * 1.25]
    axs[0].plot(lim, lim, color=INK2, lw=1, ls="--", label="Ideal (= objetivo)")
    axs[0].plot(a.target_eps, a.acked_eps, marker="o", ms=5, color=C1, lw=2, label="Confirmada por Kafka")
    axs[0].plot(a.target_eps, a.sink_eps, marker="s", ms=5, color=C2, lw=2, label="Escrita en PostgreSQL")
    if len(bb):
        axs[0].scatter(bb.target_eps, bb.acked_eps, marker="o", s=30, facecolors="white", edgecolors=C1, lw=1.5, zorder=3)
        axs[0].scatter(bb.target_eps, bb.sink_eps, marker="s", s=30, facecolors="white", edgecolors=C2, lw=1.5,
                       zorder=3, label="Serie b (marcador hueco)")
    axs[0].set_xscale("log"); axs[0].set_yscale("log")
    axs[0].set_xlabel("Tasa objetivo (ev/s)"); axs[0].set_ylabel("Tasa lograda (ev/s)")
    axs[0].legend(fontsize=6.5, loc="upper left")
    axs[1].plot(a.target_eps, a.p50_total_ms / 1000, marker="o", ms=5, color=C1, lw=2, label="Mediana")
    axs[1].plot(a.target_eps, a.p95_total_ms / 1000, marker="s", ms=5, color=C2, lw=2, label="p95")
    if len(bb):
        axs[1].scatter(bb.target_eps, bb.p50_total_ms / 1000, marker="o", s=30, facecolors="white", edgecolors=C1, lw=1.5, zorder=3)
        axs[1].scatter(bb.target_eps, bb.p95_total_ms / 1000, marker="s", s=30, facecolors="white", edgecolors=C2, lw=1.5, zorder=3)
    axs[1].set_xscale("log"); axs[1].set_yscale("log")
    axs[1].set_xlabel("Tasa objetivo (ev/s)"); axs[1].set_ylabel("Latencia emisión → PostgreSQL (s)")
    axs[1].legend(fontsize=7, loc="upper left")
    axs[0].set_title("a) Rendimiento", fontsize=9, loc="left")
    axs[1].set_title("b) Latencia", fontsize=9, loc="left")
    fig.tight_layout()
    save(fig, "fig_e2e_escala_replay")
    plt.close(fig)
    return pop


# ------------------------------------------------------------------ F3
def queries():
    p = RES / "queries.csv"
    if not p.exists():
        return None
    q = pd.read_csv(p)
    ok = q[q.error.isna()]
    med = ok.groupby(["scale", "workload", "engine"]).agg(s=("elapsed_s", "median"), rows=("rowcount", "max")).reset_index()
    names = {"w1": "W1 conteo por cámara y hora", "w2": "W2 histograma de velocidad", "w3": "W3 trayectoria de una placa",
             "w4": "W4 misma placa en $<$ 120 s", "w5": "W5 itemsets (PG self-join / Spark FP-Growth)",
             "w5sj": "W5 control: self-join en Spark"}
    body = []
    n_rows = {}
    acc = RAW / "f3_acceptance.csv"
    if acc.exists():
        a = pd.read_csv(acc)
        n_rows = a[a.check == "rows_in_scale"].set_index("scale")["rows"].to_dict()
    for sc in ["video", "replay"]:
        m = med[med.scale == sc]
        if m.empty:
            continue
        label = "Video real" if sc == "video" else "Replay simulado"
        body.append(f"\\multicolumn{{5}}{{l}}{{\\textit{{{label} ({fmt(n_rows.get(sc, np.nan))} filas)}}}}")
        for w in ["w1", "w2", "w3", "w4", "w5", "w5sj"]:
            pg = m[(m.workload == w) & (m.engine == "postgres")]
            spk = m[(m.workload == w) & (m.engine == "spark")]
            if pg.empty and spk.empty:
                continue
            g = lambda d, c: d[c].iloc[0] if len(d) else np.nan  # noqa: E731
            body.append(f"\\quad {names[w]} & {fmt(g(pg, 's') * 1000, 1)} & {fmt(g(pg, 'rows'))} & "
                        f"{fmt(g(spk, 's') * 1000, 0)} & {fmt(g(spk, 'rows'))}")
    write_tex("tab_e2e_consultas.tex", "W1--W5 sobre los datos ingeridos",
              "Tiempo mediano (3 repeticiones tras un calentamiento) de las cargas W1--W5 del Objetivo 3 sobre los "
              "datos ingeridos por el prototipo: PostgreSQL indexado y Spark sobre el lago Delta con poda de "
              "particiones. Tiempos en milisegundos.",
              "tab:e2e_consultas", "lrrrr",
              "\\textbf{Carga} & \\textbf{PG (ms)} & \\textbf{PG filas} & \\textbf{Spark (ms)} & \\textbf{Spark filas}",
              body)
    return med


# ------------------------------------------------------------------ Segunda opinión (OLMoCR)
# Versiones del aplicador de correcciones en el lago (ver README):
#   v1 (f4so_)   MERGE en plate_events cada 0,5 s, mismo pool que la ruta en línea, verificación sin poda
#   v2 (f4sov2_) MERGE cada 15 s, pool FAIR propio y poda de particiones
#   v3 (f4sov3_) FINAL: append a una tabla Delta de correcciones + plegado por lotes fuera de la ruta
SO_PREFIX = "f4sov3_"
SO_PREFIX_OLD = {"v1": "f4so_", "v2": "f4sov2_"}


def so_label(t):
    t = float(t)
    if t < 0:
        return "Sin segunda opinión"
    if t > 1:
        return "Todos los recortes"
    return f"Umbral {t:.1f}"


def second_opinion(prefix=SO_PREFIX, outputs=True, tag=""):
    """Tablas y figura de la segunda opinión asíncrona (corridas f4so_*, video real)."""
    path = RAW / "so_runs.csv"
    if not path.exists():
        return None
    so = pd.read_csv(path)
    so = so[so.run_id.astype(str).str.startswith(prefix)].copy()
    if so.empty:
        return None
    ev = pd.concat([pd.read_csv(RAW / f"so_events_{r}_anon.csv").assign(so_threshold=t)
                    for r, t in zip(so.run_id, so.so_threshold)], ignore_index=True)
    ev["so_requested"] = ev["so_requested"].astype(str).str.lower().eq("true")
    # Referencias del Objetivo 2 recalculadas desde predictions/reviewed (EasyOCR y OLMoCR por lotes).
    rev = pd.read_csv(REPO / "plate-ocr/data/refined/reviewed.csv", keep_default_na=False)
    pr = pd.read_csv(REPO / "plate-ocr/data/refined/predictions.csv", keep_default_na=False)
    refs = []
    for eng, name in (("easyocr", "EasyOCR solo (Obj. 2, por lotes)"), ("olmocr", "OLMoCR solo (Obj. 2, por lotes)")):
        b = rev.merge(pr[pr.engine == eng][["crop_path", "normalized", "latency_ms"]], on="crop_path", how="left")
        b["normalized"] = b["normalized"].fillna("")
        ok = b.normalized == b.ground_truth
        leg = b.ground_truth != ""
        c = pd.Series([cer(p, t) for p, t in zip(b.normalized, b.ground_truth)])
        refs.append({"name": name, "acc27": ok.mean(), "acc21": ok[leg].mean(), "cer27": c.mean(),
                     "lat": pd.to_numeric(b.latency_ms, errors="coerce").mean()})

    g = so.groupby("so_threshold")
    agg = g.agg(n_runs=("run_id", "size"), events=("events", "sum"), derived=("derived", "sum"),
                errors=("so_errors", "sum"), retries=("so_retries", "sum"), replaced=("replaced", "sum"),
                fixed=("replaced_fixed", "sum"), broke=("replaced_broke", "sum"),
                acc27_b=("acc27_before", "mean"), acc21_b=("acc21_before", "mean"), cer27_b=("cer27_before", "mean"),
                acc27_a=("acc27_after", "mean"), acc21_a=("acc21_after", "mean"), cer27_a=("cer27_after", "mean"),
                cer21_a=("cer21_after", "mean"), acc27_min=("acc27_after", "min"), acc27_max=("acc27_after", "max"),
                acc27_o=("acc27_override", "mean"), acc21_o=("acc21_override", "mean"),
                cer27_o=("cer27_override", "mean")).reset_index()
    rows = []
    for t, d in ev.groupby("so_threshold"):
        dd = d[d.so_requested]
        rows.append({"so_threshold": t,
                     "online_p50": d.online_total_ms.median(), "online_p95": d.online_total_ms.quantile(0.95),
                     "online_max": d.online_total_ms.max(),
                     "corr_p50": dd.corr_total_ms.median(), "corr_p95": dd.corr_total_ms.quantile(0.95),
                     "corr_max": dd.corr_total_ms.max(),
                     "olm_p50": dd.w_latency_ms.median(), "olm_p95": dd.w_latency_ms.quantile(0.95),
                     "olm_max": dd.w_latency_ms.max(), "queue_max": dd.queue_ms.max()})
    agg = agg.merge(pd.DataFrame(rows), on="so_threshold").sort_values("so_threshold")
    agg.to_csv(TAB / f"so_summary{tag}.csv", index=False)
    if not outputs:
        return agg, refs

    # Tabla 1: exactitud.
    body = [f"{r['name']} & -- & {r['acc27']:.3f} & {r['acc21']:.3f} & {r['cer27']:.3f}" for r in refs]
    for r in agg.itertuples():
        frac = f"{r.derived}/{r.events} ({100 * r.derived / r.events:.0f}\\,\\%)" if r.so_threshold >= 0 else "0"
        rng = f" [{r.acc27_min:.3f}--{r.acc27_max:.3f}]" if r.acc27_min != r.acc27_max else ""
        body.append(f"{so_label(r.so_threshold)} ({r.n_runs} corr.) & {frac} & {r.acc27_a:.3f}{rng} & "
                    f"{r.acc21_a:.3f} & {r.cer27_a:.3f}")
    write_tex("tab_e2e_segunda_opinion.tex", "Segunda opinión con OLMoCR (video real)",
              "Segunda opinión asíncrona con OLMoCR en el prototipo (una cámara real, tiempo real): fracción de "
              "recortes derivados y exactitud de la placa vigente en PostgreSQL tras la corrección, frente a la "
              "verdad de referencia (27 recortes, 21 legibles), comparada con EasyOCR y OLMoCR evaluados solos "
              "por lotes en el Objetivo 2. Se deriva si EasyOCR da una placa inválida o vacía, o confianza menor "
              "que el umbral; OLMoCR reemplaza la lectura solo si devuelve una placa válida. Entre corchetes, el "
              "rango entre corridas.",
              "tab:e2e_segunda_opinion", "lrrrr",
              "\\textbf{Configuración} & \\textbf{Derivados} & \\textbf{Exact. (27)} & \\textbf{Exact. (21)} & "
              "\\textbf{CER (27)}", body)

    # Tabla 2: latencias.
    body = []
    for r in agg.itertuples():
        corr = (f"{fmt(r.corr_p50)} & {fmt(r.corr_p95)} & {fmt(r.corr_max)}" if r.so_threshold >= 0
                else "-- & -- & --")
        olm = f"{fmt(r.olm_p50)} / {fmt(r.olm_max)}" if r.so_threshold >= 0 else "--"
        err = f"{int(r.errors)}/{int(r.retries)}" if r.so_threshold >= 0 else "--"
        body.append(f"{so_label(r.so_threshold)} & {fmt(r.online_p50)} & {fmt(r.online_p95)} & {corr} & {olm} & "
                    f"{err}")
    write_tex("tab_e2e_segunda_opinion_latencia.tex", "Latencia en línea y hasta la corrección",
              "Latencia en línea (captura a PostgreSQL) y latencia hasta la corrección (captura a corrección "
              "aplicada en PostgreSQL) por configuración de la segunda opinión, en milisegundos; OLMoCR: mediana / "
              "máximo por recorte (incluye la ida y vuelta a LM Studio en otro equipo de la red local); errores / "
              "reintentos de OLMoCR.",
              "tab:e2e_segunda_opinion_latencia", "lrrrrrrr",
              "\\textbf{Configuración} & \\textbf{En línea p50} & \\textbf{p95} & \\textbf{Corrección p50} & "
              "\\textbf{p95} & \\textbf{Máx.} & \\textbf{OLMoCR (ms)} & \\textbf{Err./reint.}", body)

    # Figura: (a) exactitud y fracción derivada por configuración; (b) latencias por evento.
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.0, 3.8), gridspec_kw={"width_ratios": [1, 1.25]})
    x = np.arange(len(agg))
    labels = [so_label(t).replace("Sin segunda opinión", "Sin 2.ª op.").replace("Todos los recortes", "Todos")
              .replace("Umbral ", "u=") for t in agg.so_threshold]
    a1.bar(x, agg.derived / agg.events, color=GRID, width=0.5, label="Fracción derivada", zorder=0)
    a1.plot(x, agg.acc27_a, marker="o", color=C1, label="Exactitud (27)")
    a1.plot(x, agg.acc21_a, marker="s", color=C2, label="Exactitud (21 legibles)")
    for r in refs:
        ls = ":" if r["name"].startswith("EasyOCR") else "--"
        a1.axhline(r["acc27"], color=INK2, lw=0.9, ls=ls)
        # Etiqueta bajo la línea, en una x donde no toca las curvas.
        olm = r["name"].startswith("OLMoCR")
        xt, yt = (-0.45, r["acc27"] + 0.015) if olm else (len(agg) / 2 + 0.1, r["acc27"] - 0.045)
        a1.text(xt, yt, r["name"].split(" (")[0] + ", Obj. 2 (27)", fontsize=7, color=INK2, ha="left")
    a1.set_xticks(x)
    a1.set_xticklabels(labels, fontsize=7, rotation=25, ha="right")
    a1.set_ylim(0, 1.0)
    a1.set_ylabel("Proporción")
    a1.set_title("(a) Exactitud tras la corrección", fontsize=9, loc="left")
    a1.legend(fontsize=7, loc="lower right")
    a1.grid(axis="x", visible=False)
    rng = np.random.default_rng(0)
    for i, t in enumerate(agg.so_threshold):
        d = ev[ev.so_threshold == t]
        on = d.online_total_ms.dropna().clip(lower=1)
        a2.scatter(i - 0.15 + rng.uniform(-0.07, 0.07, len(on)), on, s=8, color=C1, alpha=0.5, linewidths=0)
        a2.plot([i - 0.27, i - 0.03], [on.median()] * 2, color=INK, lw=1.8)
        cr = d.loc[d.so_requested, "corr_total_ms"].dropna().clip(lower=1)
        if len(cr):
            a2.scatter(i + 0.15 + rng.uniform(-0.07, 0.07, len(cr)), cr, s=8, color=C2, alpha=0.6, linewidths=0)
            a2.plot([i + 0.03, i + 0.27], [cr.median()] * 2, color=INK, lw=1.8)
    a2.set_yscale("log")
    yt = [1000, 2000, 5000, 10000, 20000]
    a2.set_yticks(yt)
    a2.set_yticklabels([f"{v:,}".replace(",", " ") for v in yt])
    a2.minorticks_off()
    a2.set_xticks(x)
    a2.set_xticklabels(labels, fontsize=7, rotation=25, ha="right")
    a2.set_ylabel("Latencia desde la captura (ms, log)")
    a2.set_title("(b) En línea frente a corrección", fontsize=9, loc="left")
    a2.scatter([], [], s=8, color=C1, label="En línea (captura → PG)")
    a2.scatter([], [], s=8, color=C2, label="Corrección (captura → PG corregido)")
    a2.plot([], [], color=INK, lw=1.8, label="Mediana")
    a2.legend(fontsize=7, loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2)
    a2.grid(axis="x", visible=False)
    fig.tight_layout()
    save(fig, "fig_e2e_segunda_opinion")
    plt.close(fig)
    return agg, refs


def so_applier_table():
    """Latencia en línea sin y con segunda opinión para cada versión del aplicador (v1-v3)."""
    path = RAW / "so_runs.csv"
    if not path.exists():
        return None
    so = pd.read_csv(path)
    rows, body = [], []
    names = {"v1": "v1: MERGE cada 0,5 s en el job", "v2": "v2: MERGE cada 15 s, pool FAIR",
             "v3": "v3: append + plegado por lotes"}
    for tag, pref in (("v1", "f4so_"), ("v2", "f4sov2_"), ("v3", SO_PREFIX)):
        s = so[so.run_id.astype(str).str.startswith(pref)]
        if s.empty:
            continue
        ev = pd.concat([pd.read_csv(RAW / f"so_events_{r}_anon.csv").assign(so_threshold=t)
                        for r, t in zip(s.run_id, s.so_threshold)], ignore_index=True)
        off, on = ev[ev.so_threshold < 0], ev[ev.so_threshold >= 0]
        r = {"version": tag, "runs_off": int((s.so_threshold < 0).sum()), "runs_so": int((s.so_threshold >= 0).sum()),
             "off_p50": off.online_total_ms.median(), "off_p95": off.online_total_ms.quantile(0.95),
             "so_p50": on.online_total_ms.median(), "so_p95": on.online_total_ms.quantile(0.95)}
        rows.append(r)
        body.append(f"{names[tag]} & {r['runs_off']} / {r['runs_so']} & {fmt(r['off_p50'])} & {fmt(r['off_p95'])} & "
                    f"{fmt(r['so_p50'])} & {fmt(r['so_p95'])}")
    if not rows:
        return None
    pd.DataFrame(rows).to_csv(TAB / "so_applier_versions.csv", index=False)
    write_tex("tab_e2e_segunda_opinion_aplicador.tex", "Latencia en línea según el aplicador",
              "Latencia en línea (captura a PostgreSQL, ms) sin y con segunda opinión para cada versión del "
              "aplicador de correcciones en el lago; corridas sin / con segunda opinión de cada versión, todas con "
              "video real en tiempo real. La versión final (v3) no escribe en la tabla principal del lago desde "
              "el job de streaming.",
              "tab:e2e_segunda_opinion_aplicador", "lrrrrr",
              "\\textbf{Aplicador} & \\textbf{Corridas} & \\textbf{Sin 2.ª op. p50} & \\textbf{p95} & "
              "\\textbf{Con 2.ª op. p50} & \\textbf{p95}", body)
    return pd.DataFrame(rows)


def main():
    TAB.mkdir(parents=True, exist_ok=True)
    FIG.mkdir(parents=True, exist_ok=True)
    runs = pd.read_csv(RES / "runs.csv")
    st = f4_stage_frame(runs)
    st.describe(percentiles=[0.5, 0.95]).T.to_csv(TAB / "f4_stage_summary.csv")
    table_f4_latency(st)
    fig_f4(st)
    # Total por corrida (para no ocultar la variabilidad entre repeticiones).
    tc = "Total (pg_loaded - capture)"
    lk = "Persistencia Delta (lake - ingest)"
    per = st.groupby("run_id").agg(n=(tc, "size"), p50=(tc, "median"), p95=(tc, lambda s: s.quantile(0.95)),
                                   mx=(tc, "max"), delta_max=(lk, "max")).reset_index()
    per.to_csv(TAB / "f4_per_run.csv", index=False)
    write_tex("tab_e2e_f4_corridas.tex", "Latencia total por corrida (video real)",
              "Latencia total de extremo a extremo (captura a PostgreSQL) por corrida con video real, y máxima "
              "duración de la escritura Delta de un microlote. Valores en milisegundos.",
              "tab:e2e_f4_corridas", "lrrrrr",
              "\\textbf{Corrida} & \\textbf{Eventos} & \\textbf{Mediana} & \\textbf{p95} & \\textbf{Máx.} & "
              "\\textbf{Delta máx.}",
              [f"{r.run_id.replace(CUR + 'f4_rt_r', 'Corrida ')} & {r.n} & {fmt(r.p50)} & {fmt(r.p95)} & {fmt(r.mx)} & "
               f"{fmt(r.delta_max)}" for r in per.itertuples()])
    # Pausas de la escritura Delta en microlotes pequeños (< 1000 filas), donde la duración
    # no depende del volumen.
    bt = pd.read_csv(RAW / f"batches_{SESSION}.csv")
    small = bt[bt.n_rows < 1000]
    pd.DataFrame([{"batches_total": len(bt), "batches_lt_1000_rows": len(small),
                   "median_delta_ms_small": small.delta_ms.median(),
                   "small_gt_3s": int((small.delta_ms > 3000).sum()), "small_gt_5s": int((small.delta_ms > 5000).sum()),
                   "max_delta_ms_small": small.delta_ms.max()}]).to_csv(TAB / "delta_stalls.csv", index=False)
    small[small.delta_ms > 5000][["batch_id", "n_rows", "t_start", "delta_ms", "jdbc_ms"]].to_csv(
        TAB / "delta_stalls_list.csv", index=False)
    base, acc = table_accuracy()
    table_counts(runs)
    d5a = f5a(runs)
    pop = f5b(runs)
    med = queries()
    for tag, pref in SO_PREFIX_OLD.items():
        old = second_opinion(pref, outputs=False, tag=f"_{tag}")
        if old is not None:
            print(f"\nSegunda opinión, aplicador {tag}:\n", old[0].round(3).to_string(index=False))
    ap = so_applier_table()
    if ap is not None:
        print("\nAplicador (latencia en línea):\n", ap.round(1).to_string(index=False))
    so = second_opinion()
    if so is not None:
        print("\nSegunda opinión:\n", so[0].round(3).to_string(index=False))
    print("F4 por etapa (ms):")
    print(st.drop(columns="run_id").describe(percentiles=[0.5, 0.95]).T[["count", "50%", "95%", "max"]].round(1).to_string())
    print("\nExactitud F4:\n", acc.to_string(index=False))
    print(f"Base Obj.2: acc27={base.ok.mean():.3f} acc21={base.loc[base.ground_truth != '', 'ok'].mean():.3f} cer={base.cer.mean():.3f}")
    if d5a is not None:
        print("\nF5a:\n", d5a.round(1).to_string(index=False))
    if pop is not None:
        print("\nF5b:\n", pop.to_string(index=False))
    if med is not None:
        print("\nF3:\n", med.to_string(index=False))


if __name__ == "__main__":
    main()
