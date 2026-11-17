from base64 import b64encode
from datetime import UTC, datetime
from typing import Literal

from nats.aio.msg import Msg
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.rejected_event import (
    RejectedEvent,
    RejectionReason,
)


class RejectedEventMapper:
    @staticmethod
    def from_message(message: Msg, error: ValidationError) -> RejectedEvent:
        metadata = message.metadata
        payload_encoding: Literal["utf-8", "base64"]
        try:
            payload = message.data.decode("utf-8")
            payload_encoding = "utf-8"
        except UnicodeDecodeError:
            payload = b64encode(message.data).decode("ascii")
            payload_encoding = "base64"
        return RejectedEvent(
            rejection_id=f"{metadata.stream}:{metadata.sequence.stream}",
            payload_encoding=payload_encoding,
            payload=payload,
            rejected_at=datetime.now(UTC),
            source_subject=message.subject,
            source_stream=metadata.stream,
            source_sequence=metadata.sequence.stream,
            errors=[
                RejectionReason(location=list(item["loc"]), code=item["type"], message=item["msg"])
                for item in error.errors(
                    include_input=False, include_context=False, include_url=False
                )
            ],
        )
