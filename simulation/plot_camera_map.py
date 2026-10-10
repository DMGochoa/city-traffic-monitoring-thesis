"""Figura para paper: red vial de Pereira (SCC más grande) + cámaras simuladas por betweenness.

Reproduce exactamente la colocación de `simulator.py` (misma semilla y muestreo).

Uso:
    python -m simulation.plot_camera_map [--out data/figures/camera_map]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import networkx as nx
import numpy as np
from matplotlib.colors import LinearSegmentedColormap, Normalize
from matplotlib.ticker import FuncFormatter

from .city import largest_strongly_connected_subgraph, load_city_graph
from .utils import load_yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = Path(__file__).resolve().parent / "config" / "default.yaml"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p.add_argument("--out", type=Path, default=REPO_ROOT / "data" / "figures" / "camera_map")
    p.add_argument("--sample-size", type=int, default=500, help="Igual a place_cameras().")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cfg = load_yaml(args.config)
    graph = load_city_graph(cfg["place"], REPO_ROOT / cfg["cache_dir"])
    graph = largest_strongly_connected_subgraph(graph)
    k = int(cfg["num_cameras"])
    print(f"[map] SCC: {graph.number_of_nodes():,} nodos, {graph.number_of_edges():,} aristas")

    # Misma llamada que place_cameras(), pero conservando los valores de centralidad.
    sample_k = min(args.sample_size, graph.number_of_nodes())
    centrality = nx.betweenness_centrality(graph, k=sample_k, seed=int(cfg["seed"]), weight="travel_time_s")
    top = sorted(centrality.items(), key=lambda kv: kv[1], reverse=True)[:k]
    nodes = [n for n, _ in top]
    bc = np.array([c for _, c in top])
    xs = np.array([graph.nodes[n]["x"] for n in nodes])
    ys = np.array([graph.nodes[n]["y"] for n in nodes])

    plt.rcParams.update({"font.family": "serif", "font.size": 9, "pdf.fonttype": 42})
    fig, ax = plt.subplots(figsize=(6.5, 6.5))

    # Red vial: un solo trazo gris recesivo por arista (geometría OSM si existe).
    segs = []
    for u, v, data in graph.edges(data=True):
        geom = data.get("geometry")
        if geom is not None:
            segs.append(np.asarray(geom.coords))
        else:
            segs.append(np.array([[graph.nodes[u]["x"], graph.nodes[u]["y"]],
                                  [graph.nodes[v]["x"], graph.nodes[v]["y"]]]))
    from matplotlib.collections import LineCollection
    ax.add_collection(LineCollection(segs, colors="#9a9a9a", linewidths=0.35, alpha=0.8, zorder=1))

    # Secuencial de un solo tono (claro -> oscuro); arranca en un tono medio para que
    # los marcadores de menor valor no desaparezcan sobre el fondo blanco.
    cmap = LinearSegmentedColormap.from_list("bc", ["#fdd49e", "#fc8d59", "#d7301f", "#7f0000"])
    norm = Normalize(vmin=bc.min(), vmax=bc.max())
    sizes = 6 + 80 * (bc - bc.min()) / (bc.max() - bc.min())
    order = np.argsort(bc)  # los más centrales se dibujan encima
    sc = ax.scatter(xs[order], ys[order], c=bc[order], s=sizes[order], cmap=cmap, norm=norm,
                    edgecolors="white", linewidths=0.4, zorder=3)

    ax.set_aspect(1.0 / np.cos(np.radians(np.mean(ys))))
    ax.autoscale_view()
    ax.set_xlabel("Longitude (°)")
    ax.set_ylabel("Latitude (°)")
    ax.tick_params(labelsize=7)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)

    cb = fig.colorbar(sc, ax=ax, fraction=0.03, pad=0.02, shrink=0.7)
    cb.set_label("Betweenness centrality")
    cb.ax.tick_params(labelsize=7)
    cb.ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.3f}"))
    cb.outline.set_visible(False)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    for ext in ("pdf", "png"):
        fig.savefig(args.out.with_suffix(f".{ext}"), dpi=300, bbox_inches="tight")
    print(f"[map] BC top-{k}: min={bc.min():.4f} max={bc.max():.4f}")
    print(f"[map] Guardado en {args.out}.pdf / .png")


if __name__ == "__main__":
    main()
