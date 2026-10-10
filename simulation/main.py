from __future__ import annotations

import argparse
import json
from pathlib import Path

from .simulator import SimConfig, run_simulation
from .utils import load_yaml, parse_iso_datetime
from .writers import DeltaStreamWriter, FanoutWriter, ParquetStreamWriter


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = Path(__file__).resolve().parent / "config" / "default.yaml"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Simulador de tráfico para dataset sintético de detecciones de cámara.")
    p.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="Ruta a YAML de configuración.")
    p.add_argument("--place", type=str, default=None, help="Lugar para OSMnx (default: del config).")
    p.add_argument("--cache-dir", type=Path, default=None, help="Directorio donde cachear el grafo.")
    p.add_argument("--output-dir", type=Path, default=None, help="Directorio de salida del Parquet.")
    p.add_argument("--num-cameras", type=int, default=None)
    p.add_argument("--min-cars", type=int, default=None)
    p.add_argument("--max-cars", type=int, default=None)
    p.add_argument("--target-samples", type=int, default=None, help="Número de eventos de detección a generar.")
    p.add_argument("--dt-seconds", type=float, default=None)
    p.add_argument("--start-time", type=str, default=None, help="ISO datetime, p. ej. 2026-05-07T08:00:00.")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--buffer-size", type=int, default=None, help="Filas por batch antes de escribir.")
    p.add_argument("--delta", action="store_true", help="Escribir también en formato Delta Lake.")
    p.add_argument("--checkpoint-every", type=int, default=None, help="Cada cuántos eventos emitidos hacer flush + checkpoint.")
    p.add_argument("--fresh", action="store_true", help="Ignorar checkpoint existente y empezar desde cero.")
    return p.parse_args()


def build_config(args: argparse.Namespace) -> tuple[SimConfig, dict]:
    cfg_yaml = load_yaml(args.config)

    place = args.place or cfg_yaml["place"]
    cache_dir = args.cache_dir or (REPO_ROOT / cfg_yaml.get("cache_dir", "data/graph_cache"))
    output_dir = args.output_dir or (REPO_ROOT / cfg_yaml.get("output_dir", "data/sim_pereira"))
    num_cameras = args.num_cameras if args.num_cameras is not None else cfg_yaml["num_cameras"]
    min_cars = args.min_cars if args.min_cars is not None else cfg_yaml["min_cars"]
    max_cars = args.max_cars if args.max_cars is not None else cfg_yaml["max_cars"]
    target_samples = args.target_samples if args.target_samples is not None else cfg_yaml["target_samples"]
    dt_seconds = args.dt_seconds if args.dt_seconds is not None else cfg_yaml["dt_seconds"]
    start_time_str = args.start_time or cfg_yaml["start_time"]
    seed = args.seed if args.seed is not None else cfg_yaml["seed"]
    checkpoint_every = args.checkpoint_every if args.checkpoint_every is not None else cfg_yaml.get("checkpoint_every", 250_000)

    cfg = SimConfig(
        place=place,
        cache_dir=Path(cache_dir),
        output_dir=Path(output_dir),
        num_cameras=int(num_cameras),
        min_cars=int(min_cars),
        max_cars=int(max_cars),
        target_samples=int(target_samples),
        dt_seconds=float(dt_seconds),
        start_time=parse_iso_datetime(start_time_str),
        distributions=cfg_yaml["distributions"],
        seed=int(seed),
        checkpoint_every=int(checkpoint_every),
        fresh=bool(args.fresh),
    )
    return cfg, cfg_yaml


def build_writer(cfg: SimConfig, args: argparse.Namespace, cfg_yaml: dict):
    buffer_size = args.buffer_size if args.buffer_size is not None else cfg_yaml.get("buffer_size", 50_000)
    parquet_w = ParquetStreamWriter(cfg.output_dir, buffer_size=buffer_size)
    if args.delta:
        delta_dir = cfg.output_dir.parent / f"{cfg.output_dir.name}_delta"
        delta_w = DeltaStreamWriter(delta_dir, buffer_size=buffer_size)
        return FanoutWriter([parquet_w, delta_w])
    return parquet_w


def main() -> None:
    args = parse_args()
    cfg, cfg_yaml = build_config(args)
    print(f"[main] Config: {json.dumps({k: str(v) for k, v in cfg.__dict__.items() if k != 'distributions'}, indent=2)}")
    writer = build_writer(cfg, args, cfg_yaml)
    stats = run_simulation(cfg, writer)
    print(f"[main] Stats: emitted={stats.emitted} spawned={stats.spawned} despawned={stats.despawned} ticks={stats.ticks} sim_seconds={stats.sim_duration_seconds:.0f}")


if __name__ == "__main__":
    main()
