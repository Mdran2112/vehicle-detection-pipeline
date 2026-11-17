import asyncio
import base64
import json
import os
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import uuid4

import nats
import pytest
from nats.js.api import AckPolicy, ConsumerConfig
from pydantic import ValidationError

from vehicle_detection.bootstrap.configuration.settings import Settings
from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.interface.messaging.consumer import Consumer
from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.tools.dlq import read_recent

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_INTEGRATION") != "1",
        reason="Requires NATS JetStream",
    ),
]


class TestDlqIntegration:
    @pytest.mark.parametrize(
        "invalid_payload,encoding", [(b"\xffinvalid", "base64"), (b'{"event_id":', "utf-8")]
    )
    def test_rejection_redelivery_deduplication_and_non_destructive_read(
        self, payload, invalid_payload, encoding
    ):
        async def scenario():
            nc = await nats.connect(
                Settings().nats_url,
                max_reconnect_attempts=1,
                reconnect_time_wait=0.1,
                connect_timeout=1,
            )
            js = nc.jetstream()
            token = uuid4().hex
            stream, subject = f"TEST_{token}", f"test.{token}"
            dlq = DeadLetterPublisher(js, f"{stream}_DLQ", f"{subject}.dlq")
            created = []
            try:
                await js.add_stream(name=stream, subjects=[subject])
                created.append(stream)
                await dlq.ensure_stream()
                created.append(dlq.stream)
                await dlq.ensure_stream()  # Server-normalized config must match on restart.
                subscription = await js.pull_subscribe(
                    subject,
                    stream=stream,
                    durable="test",
                    config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=0.5),
                )
                await js.publish(subject, invalid_payload)
                first = (await subscription.fetch(1, timeout=3))[0]
                try:
                    DetectionEvent.model_validate_json(first.data)
                except ValidationError as error:
                    await dlq.publish(first, error)
                # Stored in DLQ, but original not acked: emulate crash and reconnect.
                await nc.close()
                nc = await nats.connect(
                    Settings().nats_url,
                    max_reconnect_attempts=1,
                    reconnect_time_wait=0.1,
                    connect_timeout=1,
                )
                js = nc.jetstream()
                dlq = DeadLetterPublisher(js, dlq.stream, dlq.subject)
                subscription = await js.pull_subscribe(subject, stream=stream, durable="test")
                second = (await subscription.fetch(1, timeout=5))[0]
                assert second.metadata.num_delivered >= 2
                service = AsyncMock()
                service.execute.return_value = PersistenceResult.INSERTED

                @asynccontextmanager
                async def factory():
                    yield service

                consumer = Consumer(factory, dlq)
                await consumer.process(second)
                service.execute.assert_not_awaited()
                records = await read_recent(js, dlq.stream, 20)
                assert len(records) == 1
                record = json.loads(records[0])
                assert "schema_version" not in record
                assert record["payload_encoding"] == encoding
                restored = (
                    record["payload"].encode("utf-8")
                    if encoding == "utf-8"
                    else base64.b64decode(record["payload"], validate=True)
                )
                assert restored == first.data
                assert record["source_sequence"] == first.metadata.sequence.stream
                before = await js.stream_info(dlq.stream)
                assert records == await read_recent(js, dlq.stream, 20)
                after = await js.stream_info(dlq.stream)
                assert before.state.messages == after.state.messages == 1
                assert after.state.consumer_count == 0
                await js.publish(subject, json.dumps(payload).encode())
                await consumer.process((await subscription.fetch(1, timeout=3))[0])
                service.execute.assert_awaited_once()
                assert (await js.stream_info(dlq.stream)).state.messages == 1
            finally:
                for name in reversed(created):
                    await js.delete_stream(name)
                await nc.close()

        asyncio.run(scenario())
