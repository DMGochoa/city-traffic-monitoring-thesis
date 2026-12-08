from pydantic import BaseModel, Field
from datetime import datetime
from typing import List, Optional

class PlateEvent(BaseModel):
    plate_number: str
    timestamp: datetime
    confidence: float = Field(ge=0.0, le=1.0)
    latitude: float
    longitude: float
    camera_id: str

class Statistics(BaseModel):
    window_start: datetime
    window_end: datetime
    camera_id: str
    total_events: int
    avg_confidence: float
    suspicious_events: int

class TimeWindowStats(BaseModel):
    start_time: datetime
    end_time: datetime
    total_events: int
    suspicious_events: int
    cameras: List[str]
    avg_confidence: float

class APIResponse(BaseModel):
    status: str
    data: Optional[dict] = None
    message: Optional[str] = None