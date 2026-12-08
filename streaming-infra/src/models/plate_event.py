from dataclasses import dataclass
from datetime import datetime


@dataclass
class PlateEvent:
    plate_number: str
    timestamp: datetime
    confidence: float
    latitude: float
    longitude: float
    camera_id: str

    def to_dict(self) -> dict:
        return {
            "plate_number": self.plate_number,
            "timestamp": self.timestamp.isoformat(),
            "confidence": self.confidence,
            "latitude": self.latitude,
            "longitude": self.longitude,
            "camera_id": self.camera_id
        }