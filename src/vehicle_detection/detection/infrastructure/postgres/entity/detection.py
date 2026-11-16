from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, DateTime, Float, Identity, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from vehicle_detection.detection.infrastructure.postgres.entity.base import Base


class DetectionEntity(Base):
    __tablename__ = "vehicle_detections"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    event_id: Mapped[UUID] = mapped_column(unique=True)
    schema_version: Mapped[int] = mapped_column(Integer)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    camera_id: Mapped[str] = mapped_column(String)
    latitude: Mapped[float] = mapped_column(Float)
    longitude: Mapped[float] = mapped_column(Float)
    direction: Mapped[str] = mapped_column(String)
    plate: Mapped[str] = mapped_column(String)
    plate_confidence: Mapped[float] = mapped_column(Float)
    vehicle_type: Mapped[str] = mapped_column(String)
    brand: Mapped[str] = mapped_column(String)
    model: Mapped[str] = mapped_column(String)
    color: Mapped[str] = mapped_column(String)
    attributes_confidence: Mapped[float] = mapped_column(Float)
