from typing import Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DETECTION_")
    database_url: str = "postgresql+psycopg://detection:detection@localhost:5432/detection"
    nats_url: str = "nats://localhost:4222"
    subject: str = "camera.events.vehicle"
    stream: str = "VEHICLE_DETECTIONS"
    durable: str = "vehicle-ingestion"
    http_port: int = Field(default=8080, ge=1, le=65535)
    retry_seconds: float = Field(default=5, gt=0)

    dlq_stream: str = Field(default="VEHICLE_DETECTIONS_DLQ", min_length=1)
    dlq_subject: str = Field(default="camera.events.vehicle.dlq", min_length=1)
    dlq_max_age_seconds: float = Field(default=604800, ge=120)
    dlq_max_bytes: int = Field(default=100 * 1024 * 1024, gt=0)

    @model_validator(mode="after")
    def distinct_dlq(self) -> Self:
        if self.stream == self.dlq_stream or self.subject == self.dlq_subject:
            raise ValueError("Source and DLQ must have different streams and subjects")
        for subject in (self.subject, self.dlq_subject):
            if any(c.isspace() for c in subject) or any(c in subject for c in "*>"):
                raise ValueError("Source and DLQ subjects must be literal subjects")
            if any(not token for token in subject.split(".")):
                raise ValueError("Subject tokens must not be empty")
        return self
