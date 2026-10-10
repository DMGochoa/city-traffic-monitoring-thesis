from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Iterable, Optional, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from .vehicles import DetectionEvent


_DATA_FIELDS = [
    pa.field("timestamp", pa.timestamp("us", tz="UTC")),
    pa.field("camera_id", pa.uint16()),
    pa.field("plate", pa.string()),
    pa.field("vehicle_id", pa.uint64()),
    pa.field("node_id", pa.uint64()),
    pa.field("edge_id", pa.string()),
    pa.field("speed_kmh", pa.float32()),
    pa.field("vehicle_type", pa.dictionary(pa.int8(), pa.string())),
    pa.field("vehicle_color", pa.dictionary(pa.int8(), pa.string())),
    pa.field("heading_deg", pa.float32()),
]
_PARTITION_FIELDS = [
    pa.field("year", pa.int16()),
    pa.field("month", pa.int8()),
    pa.field("day", pa.int8()),
    pa.field("hour", pa.int8()),
]


def data_schema() -> pa.Schema:
    """Schema sin columnas de partición (las codifica el path Hive)."""
    return pa.schema(_DATA_FIELDS)


def full_schema() -> pa.Schema:
    """Schema completo incluyendo columnas de partición (para Delta)."""
    return pa.schema(_DATA_FIELDS + _PARTITION_FIELDS)


# Alias para compatibilidad
detection_schema = full_schema


def _build_arrays(events: list[DetectionEvent], include_partitions: bool) -> dict[str, list]:
    arrays = {
        "timestamp": [e.timestamp for e in events],
        "camera_id": [e.camera_id for e in events],
        "plate": [e.plate for e in events],
        "vehicle_id": [e.vehicle_id for e in events],
        "node_id": [e.node_id for e in events],
        "edge_id": [e.edge_id for e in events],
        "speed_kmh": [e.speed_kmh for e in events],
        "vehicle_type": [e.vehicle_type for e in events],
        "vehicle_color": [e.vehicle_color for e in events],
        "heading_deg": [e.heading_deg for e in events],
    }
    if include_partitions:
        arrays["year"] = [e.timestamp.year for e in events]
        arrays["month"] = [e.timestamp.month for e in events]
        arrays["day"] = [e.timestamp.day for e in events]
        arrays["hour"] = [e.timestamp.hour for e in events]
    return arrays


def events_to_record_batch(events: list[DetectionEvent], schema: pa.Schema) -> pa.RecordBatch:
    field_names = {f.name for f in schema}
    include_partitions = "year" in field_names
    arrays = _build_arrays(events, include_partitions)
    columns = [pa.array(arrays[f.name], type=f.type) for f in schema]
    return pa.RecordBatch.from_arrays(columns, schema=schema)


class StreamWriter(Protocol):
    def write_batch(self, events: list[DetectionEvent]) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class ParquetStreamWriter:
    """Escritor Parquet con buffering y particionado por hora.

    Mantiene una `pq.ParquetWriter` abierta por partición (year/month/day/hour).
    Cuando el buffer se llena, vuelca a la partición correspondiente al timestamp del primer evento del batch.
    """

    def __init__(self, output_dir: Path, buffer_size: int = 50_000):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.buffer_size = buffer_size
        self.schema = data_schema()
        self._buffer: list[DetectionEvent] = []
        self._writers: dict[tuple[int, int, int, int], pq.ParquetWriter] = {}
        self._file_counters: dict[tuple[int, int, int, int], int] = defaultdict(int)
        self.rows_written = 0

    def _writer_for(self, partition: tuple[int, int, int, int]) -> pq.ParquetWriter:
        if partition not in self._writers:
            year, month, day, hour = partition
            part_dir = self.output_dir / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / f"hour={hour:02d}"
            part_dir.mkdir(parents=True, exist_ok=True)
            file_idx = self._file_counters[partition]
            self._file_counters[partition] += 1
            file_path = part_dir / f"part-{file_idx:05d}.parquet"
            self._writers[partition] = pq.ParquetWriter(file_path, self.schema, compression="snappy")
        return self._writers[partition]

    def write_batch(self, events: list[DetectionEvent]) -> None:
        if not events:
            return
        self._buffer.extend(events)
        if len(self._buffer) >= self.buffer_size:
            self._drain_buffer()

    def _drain_buffer(self) -> None:
        if not self._buffer:
            return
        # Agrupar por partición (hora)
        groups: dict[tuple[int, int, int, int], list[DetectionEvent]] = defaultdict(list)
        for e in self._buffer:
            ts = e.timestamp
            groups[(ts.year, ts.month, ts.day, ts.hour)].append(e)
        for partition, group_events in groups.items():
            writer = self._writer_for(partition)
            batch = events_to_record_batch(group_events, self.schema)
            writer.write_batch(batch)
            self.rows_written += len(group_events)
        self._buffer.clear()

    def flush(self) -> None:
        """Vuelca buffer y cierra archivos Parquet abiertos para hacer la escritura durable.

        El siguiente write_batch abrirá nuevos archivos `part-NNNNN.parquet` en cada partición.
        """
        self._drain_buffer()
        for w in self._writers.values():
            w.close()
        self._writers.clear()

    def close(self) -> None:
        self.flush()


class DeltaStreamWriter:
    """Escritor Delta Lake con buffering. Usa lazy import de deltalake."""

    def __init__(self, output_dir: Path, buffer_size: int = 50_000):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.buffer_size = buffer_size
        self.schema = full_schema()
        self._buffer: list[DetectionEvent] = []
        self.rows_written = 0

    def write_batch(self, events: list[DetectionEvent]) -> None:
        if not events:
            return
        self._buffer.extend(events)
        if len(self._buffer) >= self.buffer_size:
            self.flush()

    def flush(self) -> None:
        if not self._buffer:
            return
        from deltalake import write_deltalake

        batch = events_to_record_batch(self._buffer, self.schema)
        table = pa.Table.from_batches([batch], schema=self.schema)
        # Delta Lake no soporta el tipo Dictionary; convertir a string plano.
        for col_name in ("vehicle_type", "vehicle_color"):
            if col_name in table.column_names:
                idx = table.column_names.index(col_name)
                table = table.set_column(idx, col_name, table.column(col_name).cast(pa.string()))
        write_deltalake(
            str(self.output_dir),
            table,
            mode="append",
            partition_by=["year", "month", "day", "hour"],
        )
        self.rows_written += len(self._buffer)
        self._buffer.clear()

    def close(self) -> None:
        self.flush()


class FanoutWriter:
    """Despacha cada batch a múltiples writers (e.g., Parquet + Delta)."""

    def __init__(self, writers: Iterable[StreamWriter]):
        self.writers = list(writers)

    def write_batch(self, events: list[DetectionEvent]) -> None:
        for w in self.writers:
            w.write_batch(events)

    def flush(self) -> None:
        for w in self.writers:
            w.flush()

    def close(self) -> None:
        for w in self.writers:
            w.close()

    @property
    def rows_written(self) -> int:
        return max((getattr(w, "rows_written", 0) for w in self.writers), default=0)
