"""Definicion de subsets por rango de fechas para los experimentos de escalabilidad."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from simulation.utils import parse_iso_datetime


@dataclass(frozen=True)
class Scale:
    name: str
    start: datetime
    end: datetime

    @property
    def days(self) -> float:
        return (self.end - self.start).total_seconds() / 86400.0


def load_scales(cfg: dict, names: Iterable[str] | None = None) -> list[Scale]:
    """Construye objetos Scale desde el bloque `scales` del YAML."""
    raw = cfg["scales"]
    keys = list(names) if names else list(raw.keys())
    out: list[Scale] = []
    for k in keys:
        if k not in raw:
            raise KeyError(f"Escala '{k}' no esta en el config; opciones: {list(raw.keys())}")
        out.append(Scale(name=k, start=parse_iso_datetime(raw[k]["start"]), end=parse_iso_datetime(raw[k]["end"])))
    return out
