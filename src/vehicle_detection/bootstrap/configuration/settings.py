from pydantic import Field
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
