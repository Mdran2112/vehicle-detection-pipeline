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
    def test_ack_after_service(self, payload, result):
        message, service = AsyncMock(), AsyncMock()
        message.data = json.dumps(payload).encode()
        calls = []

        async def execute(event):
            calls.append("commit")
            return result

        async def ack():
            calls.append("ack")

        service.execute.side_effect = execute
        message.ack.side_effect = ack

        @asynccontextmanager
        async def factory():
            yield service

        dead_letters = AsyncMock()
        asyncio.run(Consumer(factory, dead_letters).process(message))
        dead_letters.publish.assert_not_awaited()
        assert calls == ["commit", "ack"]

    def test_rejects_invalid(self, caplog):
        message, factory = AsyncMock(), Mock()
        message.data = b"not-json"
        asyncio.run(Consumer(factory, AsyncMock()).process(message))
        message.ack.assert_awaited_once()
        factory.assert_not_called()
        assert "invalid_event" in caplog.text

    @pytest.mark.parametrize("transient", [True, False])
    def test_failure(self, payload, transient):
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

    def test_fetch_timeout(self):
        async def scenario():
            stop = asyncio.Event()
            subscription = AsyncMock()

            async def fetch(**kwargs):
                stop.set()
                raise TimeoutError

            subscription.fetch.side_effect = fetch
            await Consumer(Mock(), AsyncMock()).run(subscription, stop)

        asyncio.run(scenario())
