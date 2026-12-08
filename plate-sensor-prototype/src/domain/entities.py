from __future__ import annotations
from dataclasses import dataclass
from typing import List, Tuple, Optional, Iterable, Any
import numpy as np

BBoxXYWH = Tuple[float, float, float, float]
BBoxXYXY = Tuple[float, float, float, float]

@dataclass
class Detection:
    bbox: BBoxXYWH  # (x, y, w, h)
    confidence: float
    class_id: int
    track_id: Optional[int] = None
    label: Optional[str] = None

    def to_xyxy(self) -> BBoxXYXY:
        x, y, w, h = self.bbox
        return (x, y, x + w, y + h)

@dataclass
class PlateCandidate:
    vehicle_track_id: int
    bbox: BBoxXYWH
    confidence: float
    text: Optional[str] = None
    ocr_confidence: Optional[float] = None  # nueva confianza OCR normalizada (0-1)
    pattern_valid: Optional[bool] = None    # si cumple el patrón AAA999

@dataclass
class FrameResult:
    frame_index: int
    vehicles: List[Detection]
    plates: List[PlateCandidate]

    def _py(self, v: Any):
        if isinstance(v, (np.generic,)):
            return v.item()
        if isinstance(v, (list, tuple)):
            return [self._py(x) for x in v]
        return v

    def to_dict(self):
        return {
            "frame_index": int(self.frame_index),
            "vehicles": [
                {"track_id": int(d.track_id), "bbox": [self._py(x) for x in d.bbox], "confidence": float(d.confidence), "class_id": int(d.class_id)}
                for d in self.vehicles if d.track_id is not None
            ],
            "plates": [
                {"vehicle_track_id": int(p.vehicle_track_id), "bbox": [self._py(x) for x in p.bbox], "confidence": float(p.confidence), "text": p.text, "ocr_confidence": (float(p.ocr_confidence) if p.ocr_confidence is not None else None), "pattern_valid": p.pattern_valid}
                for p in self.plates
            ],
        }

    @staticmethod
    def from_tracks(frame_index: int, tracks: Iterable, plates: List[PlateCandidate]) -> 'FrameResult':
        vehicles: List[Detection] = []
        for trk in tracks:
            if not getattr(trk, 'is_confirmed', lambda: False)():
                continue
            l, t, r, b = trk.to_ltrb()
            vehicles.append(Detection(bbox=(l, t, r - l, b - t), confidence=1.0, class_id=0, track_id=trk.track_id))
        return FrameResult(frame_index=frame_index, vehicles=vehicles, plates=plates)
