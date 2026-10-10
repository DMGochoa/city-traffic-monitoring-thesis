from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Optional

import networkx as nx
import numpy as np

from .city import edge_heading_deg, shortest_edge_data
from .plates import generate_plate


@dataclass
class Vehicle:
    vehicle_id: int
    plate: str
    vtype: str
    color: str
    route: list[int]
    speed_kmh: float
    complete_prob: float
    abandon_at_idx: Optional[int]
    route_idx: int = 0
    edge_progress_m: float = 0.0


@dataclass
class DetectionEvent:
    timestamp: datetime
    camera_id: int
    plate: str
    vehicle_id: int
    node_id: int
    edge_id: str
    speed_kmh: float
    vehicle_type: str
    vehicle_color: str
    heading_deg: float


@dataclass
class StepResult:
    detections: list[DetectionEvent] = field(default_factory=list)
    despawned: bool = False


def _sample_route(graph: nx.MultiDiGraph, rng: np.random.Generator, nodes: np.ndarray, max_attempts: int = 20) -> Optional[list[int]]:
    for _ in range(max_attempts):
        origin, destination = rng.choice(nodes, size=2, replace=False)
        try:
            path = nx.shortest_path(graph, source=int(origin), target=int(destination), weight="travel_time_s")
        except nx.NetworkXNoPath:
            continue
        if len(path) >= 2:
            return [int(n) for n in path]
    return None


def spawn_vehicle(
    graph: nx.MultiDiGraph,
    rng: np.random.Generator,
    nodes: np.ndarray,
    distributions: dict,
    next_vehicle_id: int,
) -> Optional[Vehicle]:
    route = _sample_route(graph, rng, nodes)
    if route is None:
        return None

    vtypes = distributions["vehicle_types"]
    vtype = str(rng.choice(list(vtypes.keys()), p=list(vtypes.values())))

    colors = distributions["vehicle_colors"]
    color = str(rng.choice(list(colors.keys()), p=list(colors.values())))

    speed_range = distributions["speed_kmh_range"]
    speed_kmh = float(rng.uniform(speed_range[0], speed_range[1]))

    cp_a, cp_b = distributions["complete_prob_beta"]
    complete_prob = float(rng.beta(cp_a, cp_b))

    will_complete = rng.random() < complete_prob
    if will_complete or len(route) <= 2:
        abandon_at_idx = None
    else:
        abandon_at_idx = int(rng.integers(1, len(route) - 1))

    plate = generate_plate(rng, vtype)

    return Vehicle(
        vehicle_id=next_vehicle_id,
        plate=plate,
        vtype=vtype,
        color=color,
        route=route,
        speed_kmh=speed_kmh,
        complete_prob=complete_prob,
        abandon_at_idx=abandon_at_idx,
    )


def step(
    vehicle: Vehicle,
    dt_seconds: float,
    graph: nx.MultiDiGraph,
    cameras: dict[int, int],
    sim_time: datetime,
) -> StepResult:
    """Avanza el vehículo dt_seconds. Puede cruzar varios nodos en un tick si dt es grande.

    Modifica `vehicle` in-place y devuelve detecciones generadas + flag despawn.
    """
    result = StepResult()
    distance_to_travel = vehicle.speed_kmh / 3.6 * dt_seconds

    while distance_to_travel > 0:
        if vehicle.route_idx >= len(vehicle.route) - 1:
            result.despawned = True
            return result

        u = vehicle.route[vehicle.route_idx]
        v = vehicle.route[vehicle.route_idx + 1]
        edge_data = shortest_edge_data(graph, u, v)
        edge_length = float(edge_data.get("length_m", 50.0))
        remaining_on_edge = edge_length - vehicle.edge_progress_m

        if distance_to_travel < remaining_on_edge:
            vehicle.edge_progress_m += distance_to_travel
            distance_to_travel = 0.0
            break

        distance_to_travel -= remaining_on_edge
        vehicle.route_idx += 1
        vehicle.edge_progress_m = 0.0

        if v in cameras:
            heading = edge_heading_deg(graph, u, v)
            result.detections.append(
                DetectionEvent(
                    timestamp=sim_time,
                    camera_id=cameras[v],
                    plate=vehicle.plate,
                    vehicle_id=vehicle.vehicle_id,
                    node_id=int(v),
                    edge_id=f"{u}-{v}",
                    speed_kmh=vehicle.speed_kmh,
                    vehicle_type=vehicle.vtype,
                    vehicle_color=vehicle.color,
                    heading_deg=heading,
                )
            )

        if vehicle.abandon_at_idx is not None and vehicle.route_idx >= vehicle.abandon_at_idx:
            result.despawned = True
            return result

        if vehicle.route_idx >= len(vehicle.route) - 1:
            result.despawned = True
            return result

    return result
