from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True, slots=True)
class Detection:
    event_id: UUID
    schema_version: int
    detected_at: datetime
    camera_id: str
    latitude: float
    longitude: float
    direction: str
    plate: str
    plate_confidence: float
    vehicle_type: str
    brand: str
    model: str
    color: str
    attributes_confidence: float
