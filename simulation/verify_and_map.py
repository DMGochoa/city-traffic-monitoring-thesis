"""Verifica el dataset generado por `simulation.main` y renderiza una trayectoria en mapa.

Uso:
    python -m simulation.verify_and_map [--vehicle-id N] [--top-n 10] [--out trajectory.html]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import folium
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .city import load_city_graph, largest_strongly_connected_subgraph, place_cameras
from .utils import load_yaml


def _valid_parquet_files(root: Path) -> tuple[list[str], list[Path]]:
    """Devuelve (files_validos, files_corruptos). Verifica abriendo el footer."""
    files = sorted(Path(root).rglob("*.parquet"))
    good: list[str] = []
    bad: list[Path] = []
    for f in files:
        try:
            pq.ParquetFile(f).metadata  # toca el footer
            good.append(str(f))
        except Exception:
            bad.append(f)
    return good, bad

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = Path(__file__).resolve().parent / "config" / "default.yaml"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p.add_argument("--data-dir", type=Path, default=None, help="Override data dir (default: del config).")
    p.add_argument("--vehicle-id", type=int, default=None, help="Si no se pasa, escoge el top por # detecciones.")
    p.add_argument("--top-n", type=int, default=5, help="Cuantos vehiculos top mostrar.")
    p.add_argument("--out", type=Path, default=REPO_ROOT / "data" / "trajectory.html")
    p.add_argument("--sample-rows", type=int, default=5_000_000, help="Filas a escanear para escoger un vehiculo.")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cfg = load_yaml(args.config)
    data_dir = args.data_dir or (REPO_ROOT / cfg.get("output_dir", "data/sim_pereira"))
    print(f"[verify] Dataset: {data_dir}")

    print("[verify] Listando archivos parquet y validando footers...")
    good_files, bad_files = _valid_parquet_files(data_dir)
    print(f"[verify] Validos: {len(good_files)}    Corruptos: {len(bad_files)}")
    for b in bad_files:
        print(f"   [corrupto] {b}")

    dataset = ds.dataset(good_files, format="parquet", partitioning="hive")
    print(f"[verify] Schema:\n{dataset.schema}")

    # Conteo total (rapido en parquet con metadata).
    total = dataset.count_rows()
    print(f"[verify] Filas totales: {total:,}")

    # Min/max timestamp
    scanner = dataset.scanner(columns=["timestamp"])
    ts_min = pc.min(scanner.to_table()["timestamp"]).as_py()
    scanner2 = dataset.scanner(columns=["timestamp"])
    ts_max = pc.max(scanner2.to_table()["timestamp"]).as_py()
    print(f"[verify] Rango timestamp: {ts_min} -> {ts_max}")

    # Top vehiculos por # detecciones, sobre una muestra (todo el dataset puede ser caro).
    print(f"[verify] Escaneando hasta {args.sample_rows:,} filas para top-N vehiculos...")
    sample_tbl = dataset.scanner(columns=["vehicle_id"], batch_size=200_000).head(args.sample_rows)
    counts = sample_tbl.group_by("vehicle_id").aggregate([("vehicle_id", "count")])
    counts = counts.sort_by([("vehicle_id_count", "descending")])
    top = counts.slice(0, args.top_n).to_pylist()
    print(f"[verify] Top {args.top_n} vehiculos en la muestra (detecciones):")
    for r in top:
        print(f"   vehicle_id={r['vehicle_id']:>10}  detecciones={r['vehicle_id_count']}")

    target_vehicle = args.vehicle_id if args.vehicle_id is not None else top[0]["vehicle_id"]
    print(f"[verify] Usando vehicle_id={target_vehicle}")

    # Lee todas las detecciones de ese vehiculo, ordenadas por timestamp.
    filt = pc.equal(ds.field("vehicle_id"), target_vehicle)
    veh_tbl = dataset.to_table(
        filter=filt,
        columns=["timestamp", "camera_id", "plate", "vehicle_id", "node_id", "edge_id",
                 "speed_kmh", "vehicle_type", "vehicle_color", "heading_deg"],
    )
    veh_tbl = veh_tbl.sort_by([("timestamp", "ascending")])
    n = veh_tbl.num_rows
    print(f"[verify] {n} detecciones para vehicle_id={target_vehicle}")
    if n == 0:
        print("[verify] Sin detecciones, abortando.")
        return

    # Cargar el grafo para mapear node_id -> lat/lon
    place = cfg["place"]
    cache_dir = REPO_ROOT / cfg.get("cache_dir", "data/graph_cache")
    print(f"[verify] Cargando grafo: {place}")
    graph = load_city_graph(place, cache_dir)
    graph = largest_strongly_connected_subgraph(graph)
    cameras = place_cameras(graph, cfg["num_cameras"], cfg["seed"])
    cam_to_node = {cam_id: node for node, cam_id in cameras.items()}
    print(f"[verify] {len(cameras)} camaras en el grafo.")

    # Coordenadas de nodos
    node_pos = {nid: (graph.nodes[nid]["y"], graph.nodes[nid]["x"]) for nid in graph.nodes()}

    plate = veh_tbl["plate"][0].as_py()
    vtype = veh_tbl["vehicle_type"][0].as_py()
    vcolor = veh_tbl["vehicle_color"][0].as_py()
    print(f"[verify] Vehiculo: placa={plate} tipo={vtype} color={vcolor}")

    # Centro del mapa = primer punto del recorrido
    first_node = veh_tbl["node_id"][0].as_py()
    center = node_pos.get(first_node, (4.8133, -75.6961))  # Pereira por si acaso
    m = folium.Map(location=center, zoom_start=14, tiles="cartodbpositron")

    # Pintar todas las camaras (gris claro)
    cam_layer = folium.FeatureGroup(name=f"Camaras ({len(cameras)})", show=True)
    for cam_id, node in cameras.items():
        if node not in node_pos:
            continue
        lat, lon = node_pos[node]
        folium.CircleMarker(
            location=(lat, lon),
            radius=2,
            color="#888888",
            fill=True,
            fill_opacity=0.4,
            popup=f"camera_id={cam_id}<br>node={node}",
        ).add_to(cam_layer)
    cam_layer.add_to(m)

    # Trayectoria del vehiculo
    traj_layer = folium.FeatureGroup(name=f"Trayectoria {plate}", show=True)
    coords: list[tuple[float, float]] = []
    rows = veh_tbl.to_pylist()
    for i, row in enumerate(rows):
        node = row["node_id"]
        if node not in node_pos:
            continue
        lat, lon = node_pos[node]
        coords.append((lat, lon))
        popup = (
            f"<b>#{i+1}</b><br>"
            f"timestamp: {row['timestamp']}<br>"
            f"camera_id: {row['camera_id']}<br>"
            f"node_id: {node}<br>"
            f"speed: {row['speed_kmh']:.1f} km/h<br>"
            f"heading: {row['heading_deg']:.1f}°<br>"
            f"edge: {row['edge_id']}"
        )
        color = "#22c55e" if i == 0 else "#ef4444" if i == len(rows) - 1 else "#2563eb"
        folium.CircleMarker(
            location=(lat, lon),
            radius=6,
            color=color,
            fill=True,
            fill_opacity=0.9,
            popup=folium.Popup(popup, max_width=300),
            tooltip=f"#{i+1} cam={row['camera_id']}",
        ).add_to(traj_layer)

    if len(coords) >= 2:
        folium.PolyLine(coords, color="#2563eb", weight=4, opacity=0.7).add_to(traj_layer)

    traj_layer.add_to(m)
    folium.LayerControl(collapsed=False).add_to(m)

    # Ajustar bbox al recorrido
    if coords:
        lats = [c[0] for c in coords]
        lons = [c[1] for c in coords]
        m.fit_bounds([[min(lats), min(lons)], [max(lats), max(lons)]])

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    m.save(str(out))
    print(f"[verify] Mapa guardado en: {out}")
    print(f"[verify] Abrelo en el navegador para verlo.")


if __name__ == "__main__":
    main()
