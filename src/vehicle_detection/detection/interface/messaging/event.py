from datetime import datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

Text = Annotated[str, Field(min_length=1, pattern=r"\S")]
Confidence = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]


class Contract(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")


class Camera(Contract):
    camera_id: Text
    latitude: Annotated[float, Field(ge=-90, le=90, allow_inf_nan=False)]
    longitude: Annotated[float, Field(ge=-180, le=180, allow_inf_nan=False)]
    direction: Literal["N", "S", "E", "W"]


class Plate(Contract):
    text: Text
    confidence: Confidence


class Vehicle(Contract):
    type: Text
    brand: Text
    model: Text
    color: Text
    attributes_confidence: Confidence


class DetectionEvent(Contract):
    event_id: UUID
    schema_version: Annotated[int, Field(ge=1, le=1)]
    detected_at: datetime
    camera: Camera
    plate: Plate
    vehicle: Vehicle

    @field_validator("detected_at")
    @classmethod
    def utc_timestamp(cls, value: datetime) -> datetime:
        if value.utcoffset() != timedelta(0):
            raise ValueError("detected_at must have UTC timezone")
        return value
