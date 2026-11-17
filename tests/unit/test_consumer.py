import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.exc import OperationalError

from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.interface.messaging.consumer import Consumer


class TestConsumer:
    @pytest.mark.parametrize("result", list(PersistenceResult))
    def test_acknowledges_processed_and_duplicate_events(self, payload, result):
        message, service = AsyncMock(), AsyncMock()
        message.data = json.dumps(payload).encode()

        async def execute(event):
            message.ack.assert_not_awaited()
            assert str(event.event_id) == payload["event_id"]
            return result

        service.execute.side_effect = execute

        @asynccontextmanager
        async def factory():
            yield service

        dead_letters = AsyncMock()
        asyncio.run(Consumer(factory, dead_letters).process(message))
        service.execute.assert_awaited_once()
        message.ack.assert_awaited_once()
        dead_letters.publish.assert_not_awaited()

    def test_invalid_message_goes_to_dlq_before_acknowledgment(self):
        message, factory, dead_letters = AsyncMock(), Mock(), AsyncMock()
        message.data = b"not-json"

        async def publish(rejected, error):
            assert rejected is message
            message.ack.assert_not_awaited()
            return "SOURCE:42"

        dead_letters.publish.side_effect = publish
        asyncio.run(Consumer(factory, dead_letters).process(message))
        dead_letters.publish.assert_awaited_once()
        message.ack.assert_awaited_once()
        factory.assert_not_called()

    def test_dlq_failure_leaves_message_for_retry(self):
        message, dead_letters = AsyncMock(), AsyncMock()
        message.data = b"not-json"
        dead_letters.publish.side_effect = TimeoutError()
        asyncio.run(Consumer(Mock(), dead_letters, retry_seconds=0.001).process(message))
        message.ack.assert_not_awaited()
        message.nak.assert_awaited_once_with(delay=0.001)

    @pytest.mark.parametrize("transient", [True, False])
    def test_processing_failure_does_not_acknowledge(self, payload, transient):
        message, service = AsyncMock(), AsyncMock()
        message.data = json.dumps(payload).encode()
        service.execute.side_effect = (
            OperationalError("insert", {}, Exception("offline"))
            if transient
            else RuntimeError("bug")
        )

        @asynccontextmanager
        async def factory():
            yield service

        dead_letters = AsyncMock()
        consumer = Consumer(factory, dead_letters, retry_seconds=0.001)
        if transient:
            asyncio.run(consumer.process(message))
            message.nak.assert_awaited_once_with(delay=0.001)
        else:
            with pytest.raises(RuntimeError):
                asyncio.run(consumer.process(message))
        message.ack.assert_not_awaited()
        dead_letters.publish.assert_not_awaited()
