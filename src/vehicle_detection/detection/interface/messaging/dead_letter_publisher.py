from nats.aio.msg import Msg
from nats.js.api import DiscardPolicy, RetentionPolicy, StorageType, StreamConfig
from nats.js.client import JetStreamContext
from nats.js.errors import NotFoundError
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.mappers.rejected_event_mapper import (
    RejectedEventMapper,
)


class DeadLetterPublisher:
    def __init__(
        self,
        jetstream: JetStreamContext,
        stream: str,
        subject: str,
        max_age: float = 604800,
        max_bytes: int = 100 * 1024 * 1024,
    ) -> None:
        self.jetstream = jetstream
        self.stream = stream
        self.subject = subject
        self.config = StreamConfig(
            name=stream,
            subjects=[subject],
            storage=StorageType.FILE,
            retention=RetentionPolicy.LIMITS,
            discard=DiscardPolicy.OLD,
            max_age=max_age,
            max_bytes=max_bytes,
            duplicate_window=120,
        )

    async def ensure_stream(self) -> None:
        try:
            info = await self.jetstream.stream_info(self.stream)
        except NotFoundError:
            await self.jetstream.add_stream(config=self.config)
            return
        for field in (
            "subjects",
            "storage",
            "retention",
            "discard",
            "max_age",
            "max_bytes",
            "duplicate_window",
        ):
            if getattr(info.config, field) != getattr(self.config, field):
                raise ValueError(
                    f"DLQ stream {self.stream}: incompatible configuration for {field}"
                )
        if info.config.no_ack or info.config.sealed or info.config.mirror is not None:
            raise ValueError(f"DLQ stream {self.stream} cannot accept confirmed publications")

    async def publish(self, message: Msg, error: ValidationError) -> str:
        rejection = RejectedEventMapper.from_message(message, error)
        await self.jetstream.publish(
            self.subject,
            rejection.model_dump_json().encode("utf-8"),
            stream=self.stream,
            headers={"Nats-Msg-Id": rejection.rejection_id},
            timeout=5,
        )
        return rejection.rejection_id
