from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class RejectionReason(BaseModel):
    location: list[str | int]
    code: str
    message: str


class RejectedEvent(BaseModel):
    model_config = ConfigDict(frozen=True)
    rejection_id: str
    payload_encoding: Literal["utf-8", "base64"]
    payload: str
    rejected_at: datetime
    source_subject: str
    source_stream: str
    source_sequence: int
    errors: list[RejectionReason]
