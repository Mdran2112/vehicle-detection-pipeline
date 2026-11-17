import asyncio
import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager

from nats.aio.msg import Msg
from nats.js.client import JetStreamContext
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from vehicle_detection.detection.application.ingest import IngestDetection
from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)
from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from vehicle_detection.detection.interface.messaging.event import DetectionEvent

logger = logging.getLogger(__name__)


class Consumer:
    def __init__(
        self,
        ingest_detection_factory: Callable[[], AbstractAsyncContextManager[IngestDetection]],
        dead_letter_publisher: DeadLetterPublisher,
        retry_seconds: float = 5,
    ) -> None:
        self.ingest_detection_factory = ingest_detection_factory
        self.retry_seconds = retry_seconds
        self.dead_letter_publisher = dead_letter_publisher

    async def run(
            self, subscription: JetStreamContext.PullSubscription, stop: asyncio.Event
    ) -> None:
        while not stop.is_set():
            try:
                messages = await subscription.fetch(batch=1, timeout=1)
            except TimeoutError:
                continue
            for message in messages:
                await self.process(message)

    async def process(self, message: Msg) -> None:
        try:
            event = DetectionEvent.model_validate_json(message.data)
        except ValidationError as error:
            logger.warning("invalid_event", extra={"errors": error.errors(include_input=False)})
            rejection_id = await self._to_dlq(message, error)
            if rejection_id is None:
                return
            logger.warning("event_sent_to_dlq rejection_id=%s", rejection_id)
            await message.ack()
            return
        try:
            async with self.ingest_detection_factory() as ingest_detection:
                result = await ingest_detection.execute(DetectionEventMapper.to_domain(event))
        except OperationalError:
            logger.exception("database_unavailable", extra={"event_id": str(event.event_id)})
            await message.nak(delay=self.retry_seconds)
            await asyncio.sleep(self.retry_seconds)
            return
        logger.info(
            "event_processed", extra={"event_id": str(event.event_id), "result": result.value}
        )
        await message.ack()

    async def _to_dlq(self, message: Msg, error: ValidationError) -> str | None:
        try:
            rejection_id = await self.dead_letter_publisher.publish(message, error)
            return rejection_id
        except Exception:
            logger.exception("dlq_publish_failed; original message remains pending")
            await message.nak(delay=self.retry_seconds)
            await asyncio.sleep(self.retry_seconds)
            return None