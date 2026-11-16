from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING

from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from vehicle_detection.detection.domain.mappers.detection_event_mapper import (
    DetectionEventMapper,
)
from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.detection.application.ingest import IngestDetection

if TYPE_CHECKING:
    from nats.aio.msg import Msg
    from nats.js.client import JetStreamContext

logger = logging.getLogger(__name__)


class Consumer:
    def __init__(
        self,
        service_factory: Callable[[], AbstractAsyncContextManager[IngestDetection]],
        retry_seconds: float = 5,
    ) -> None:
        self.service_factory = service_factory
        self.retry_seconds = retry_seconds

    async def process(self, message: Msg) -> None:
        try:
            event = DetectionEvent.model_validate_json(message.data)
        except ValidationError as error:
            logger.warning("invalid_event", extra={"errors": error.errors(include_input=False)})
            await message.ack()
            return
        try:
            async with self.service_factory() as service:
                result = await service.execute(DetectionEventMapper.to_domain(event))
        except OperationalError:
            logger.exception("database_unavailable", extra={"event_id": str(event.event_id)})
            await message.nak(delay=self.retry_seconds)
            await asyncio.sleep(self.retry_seconds)
            return
        logger.info(
            "event_processed", extra={"event_id": str(event.event_id), "result": result.value}
        )
        await message.ack()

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
