from __future__ import annotations

import hashlib
import json
import os
import pickle
import signal
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import networkx as nx
import numpy as np
from tqdm import tqdm

from .city import largest_strongly_connected_subgraph, load_city_graph, place_cameras
from .vehicles import Vehicle, spawn_vehicle, step
from .writers import StreamWriter

CHECKPOINT_VERSION = 1


@dataclass
class SimConfig:
    place: str
    cache_dir: Path
    output_dir: Path
    num_cameras: int
    min_cars: int
    max_cars: int
    target_samples: int
    dt_seconds: float
    start_time: datetime
    distributions: dict
    seed: int = 42
    checkpoint_every: int = 250_000
    fresh: bool = False


@dataclass
class SimStats:
    emitted: int = 0
    spawned: int = 0
    despawned: int = 0
    ticks: int = 0
    sim_duration_seconds: float = 0.0


def _config_hash(cfg: SimConfig) -> str:
    """Hash de los campos del config que afectan la simulación.

    Excluye `target_samples` (se permite extender la corrida) y rutas de salida.
    """
    payload = json.dumps(
        {
            "place": cfg.place,
            "num_cameras": cfg.num_cameras,
            "min_cars": cfg.min_cars,
            "max_cars": cfg.max_cars,
            "dt_seconds": cfg.dt_seconds,
            "start_time": cfg.start_time.isoformat(),
            "distributions": cfg.distributions,
            "seed": cfg.seed,
        },
        sort_keys=True,
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _checkpoint_path(output_dir: Path) -> Path:
    return Path(output_dir) / "_checkpoint.pkl"


def save_checkpoint(
    path: Path,
    sim_time: datetime,
    next_vehicle_id: int,
    active: dict[int, Vehicle],
    stats: SimStats,
    rng: np.random.Generator,
    config_hash: str,
) -> None:
    """Escribe checkpoint atómicamente: pickle a `_checkpoint.tmp`, fsync, rename."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    payload = {
        "version": CHECKPOINT_VERSION,
        "config_hash": config_hash,
        "sim_time": sim_time,
        "next_vehicle_id": next_vehicle_id,
        "active": active,
        "stats": stats,
        "rng_state": rng.bit_generator.state,
    }
    with open(tmp, "wb") as f:
        pickle.dump(payload, f, protocol=pickle.HIGHEST_PROTOCOL)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


def load_checkpoint(path: Path) -> dict[str, Any] | None:
    path = Path(path)
    if not path.exists():
        return None
    with open(path, "rb") as f:
        payload = pickle.load(f)
    if payload.get("version") != CHECKPOINT_VERSION:
        raise RuntimeError(
            f"Checkpoint con versión {payload.get('version')} incompatible (esperado {CHECKPOINT_VERSION})."
        )
    return payload


def run_simulation(cfg: SimConfig, writer: StreamWriter) -> SimStats:
    print(f"[sim] Cargando grafo: {cfg.place}")
    graph = load_city_graph(cfg.place, cfg.cache_dir)
    print(f"[sim] Grafo crudo: {graph.number_of_nodes()} nodos, {graph.number_of_edges()} aristas")

    graph = largest_strongly_connected_subgraph(graph)
    print(f"[sim] LSCC: {graph.number_of_nodes()} nodos, {graph.number_of_edges()} aristas")

    cameras = place_cameras(graph, cfg.num_cameras, cfg.seed)
    print(f"[sim] Cámaras colocadas: {len(cameras)}")

    rng = np.random.default_rng(cfg.seed)
    nodes_arr = np.array(list(graph.nodes()), dtype=np.int64)

    active: dict[int, Vehicle] = {}
    next_vehicle_id = 1
    sim_time = cfg.start_time
    stats = SimStats()

    cfg_hash = _config_hash(cfg)
    ckpt_path = _checkpoint_path(cfg.output_dir)

    # Resume si existe checkpoint y no se pidió --fresh
    if not cfg.fresh:
        ckpt = load_checkpoint(ckpt_path)
        if ckpt is not None:
            if ckpt["config_hash"] != cfg_hash:
                raise RuntimeError(
                    f"Checkpoint en {ckpt_path} tiene config_hash distinto. "
                    f"Esto indica que cambió un parámetro relevante (place, num_cameras, "
                    f"min/max_cars, dt, start_time, seed o distributions). "
                    f"Borra el checkpoint o usa --fresh para empezar desde cero."
                )
            sim_time = ckpt["sim_time"]
            next_vehicle_id = ckpt["next_vehicle_id"]
            active = ckpt["active"]
            stats = ckpt["stats"]
            rng.bit_generator.state = ckpt["rng_state"]
            print(
                f"[sim] Resumido desde checkpoint: emitted={stats.emitted} "
                f"active={len(active)} sim_time={sim_time.isoformat()}"
            )
        else:
            print(f"[sim] No hay checkpoint. Iniciando desde cero.")
    elif ckpt_path.exists():
        print(f"[sim] --fresh: ignorando checkpoint existente en {ckpt_path}")

    last_checkpoint_at = stats.emitted
    interrupted = False

    def _on_signal(sig, frame):
        nonlocal interrupted
        interrupted = True
        print(f"\n[sim] Señal {sig} recibida; haré checkpoint y saldré tras el tick actual.")

    prev_handlers = {}
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            prev_handlers[sig] = signal.signal(sig, _on_signal)
        except (ValueError, OSError):
            pass  # signal no disponible en este thread/SO

    pbar = tqdm(total=cfg.target_samples, initial=stats.emitted, desc="detecciones", unit="evt")
    try:
        while stats.emitted < cfg.target_samples and not interrupted:
            target_pop = int(rng.integers(cfg.min_cars, cfg.max_cars + 1))
            spawn_attempts = 0
            while len(active) < target_pop and spawn_attempts < 5 * target_pop:
                v = spawn_vehicle(graph, rng, nodes_arr, cfg.distributions, next_vehicle_id)
                spawn_attempts += 1
                if v is None:
                    continue
                active[v.vehicle_id] = v
                next_vehicle_id += 1
                stats.spawned += 1

            events = []
            to_remove: list[int] = []
            for vid, vehicle in active.items():
                result = step(vehicle, cfg.dt_seconds, graph, cameras, sim_time)
                if result.detections:
                    events.extend(result.detections)
                if result.despawned:
                    to_remove.append(vid)
            for vid in to_remove:
                del active[vid]
                stats.despawned += 1

            if events:
                writer.write_batch(events)
                pbar.update(len(events))
                stats.emitted += len(events)

            sim_time += timedelta(seconds=cfg.dt_seconds)
            stats.ticks += 1

            # Checkpoint periódico
            if stats.emitted - last_checkpoint_at >= cfg.checkpoint_every:
                writer.flush()
                save_checkpoint(ckpt_path, sim_time, next_vehicle_id, active, stats, rng, cfg_hash)
                last_checkpoint_at = stats.emitted
                pbar.set_postfix_str(f"ckpt@{stats.emitted}")
    finally:
        pbar.close()
        # Restaurar handlers originales
        for sig, h in prev_handlers.items():
            try:
                signal.signal(sig, h)
            except (ValueError, OSError):
                pass
        # Flush final + checkpoint final
        try:
            writer.flush()
            save_checkpoint(ckpt_path, sim_time, next_vehicle_id, active, stats, rng, cfg_hash)
        finally:
            writer.close()

    if interrupted:
        print(f"[sim] Interrumpido. Estado guardado en {ckpt_path}. Reanuda con `python -m simulation.main` (sin --fresh).")
    elif stats.emitted >= cfg.target_samples:
        # Corrida exitosa: borrar checkpoint para que la próxima ejecución
        # con el mismo output_dir empiece limpia (a menos que el usuario aumente target_samples).
        # Lo dejamos como una marca para extender — eliminar es opcional.
        pass

    stats.sim_duration_seconds = stats.ticks * cfg.dt_seconds
    return stats
