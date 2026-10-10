from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import networkx as nx
import numpy as np

DEFAULT_MAXSPEED_KMH = 40.0


def parse_maxspeed(value: Any) -> float:
    """Normaliza el atributo `maxspeed` de OSM (str/list/None) a km/h."""
    if value is None:
        return DEFAULT_MAXSPEED_KMH
    if isinstance(value, list):
        speeds = [parse_maxspeed(v) for v in value]
        return float(np.mean(speeds)) if speeds else DEFAULT_MAXSPEED_KMH
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().lower()
    try:
        if "mph" in s:
            return float(s.replace("mph", "").strip()) * 1.609344
        return float(s.split()[0])
    except (ValueError, IndexError):
        return DEFAULT_MAXSPEED_KMH


def load_city_graph(place: str, cache_dir: Path) -> nx.MultiDiGraph:
    """Carga el grafo de la ciudad desde caché o lo descarga vía OSMnx."""
    import osmnx as ox

    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    safe_name = place.replace(",", "").replace(" ", "_").lower()
    cache_path = cache_dir / f"{safe_name}.graphml"

    if cache_path.exists():
        graph = ox.load_graphml(cache_path)
    else:
        graph = ox.graph_from_place(place, network_type="drive")
        ox.save_graphml(graph, cache_path)

    for u, v, key, data in graph.edges(keys=True, data=True):
        data["maxspeed_kmh"] = parse_maxspeed(data.get("maxspeed"))
        length = data.get("length")
        data["length_m"] = float(length) if length is not None else 50.0
        data["travel_time_s"] = data["length_m"] / max(data["maxspeed_kmh"] / 3.6, 1.0)

    return graph


def largest_strongly_connected_subgraph(graph: nx.MultiDiGraph) -> nx.MultiDiGraph:
    """Devuelve el subgrafo del componente fuertemente conectado más grande."""
    largest = max(nx.strongly_connected_components(graph), key=len)
    return graph.subgraph(largest).copy()


def place_cameras(
    graph: nx.MultiDiGraph,
    k: int,
    seed: int,
    sample_size: int = 500,
) -> dict[int, int]:
    """Coloca K cámaras en los nodos con mayor betweenness centrality.

    Args:
        graph: grafo de la ciudad.
        k: número de cámaras a colocar.
        seed: semilla para muestreo de betweenness.
        sample_size: nodos fuente a usar en betweenness aproximada.

    Returns:
        dict {node_id: camera_id} con camera_id en [0, k).
    """
    n_nodes = graph.number_of_nodes()
    if k >= n_nodes:
        # Todos los nodos tienen cámara (caso degenerado)
        return {node: idx for idx, node in enumerate(graph.nodes())}

    sample_k = min(sample_size, n_nodes)
    centrality = nx.betweenness_centrality(graph, k=sample_k, seed=seed, weight="travel_time_s")
    top_nodes = sorted(centrality.items(), key=lambda kv: kv[1], reverse=True)[:k]
    return {node: idx for idx, (node, _) in enumerate(top_nodes)}


def edge_heading_deg(graph: nx.MultiDiGraph, u: int, v: int) -> float:
    """Calcula el rumbo (grados, 0=norte, sentido horario) de la arista u→v."""
    nu = graph.nodes[u]
    nv = graph.nodes[v]
    lat1, lon1 = math.radians(nu["y"]), math.radians(nu["x"])
    lat2, lon2 = math.radians(nv["y"]), math.radians(nv["x"])
    dlon = lon2 - lon1
    x = math.sin(dlon) * math.cos(lat2)
    y = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
    bearing = math.degrees(math.atan2(x, y))
    return (bearing + 360.0) % 360.0


def shortest_edge_data(graph: nx.MultiDiGraph, u: int, v: int) -> dict[str, Any]:
    """En MultiDiGraph puede haber aristas paralelas; devuelve la de menor `travel_time_s`."""
    edges = graph.get_edge_data(u, v)
    if not edges:
        return {"length_m": 50.0, "maxspeed_kmh": DEFAULT_MAXSPEED_KMH, "travel_time_s": 50.0 / (DEFAULT_MAXSPEED_KMH / 3.6)}
    return min(edges.values(), key=lambda d: d.get("travel_time_s", float("inf")))
