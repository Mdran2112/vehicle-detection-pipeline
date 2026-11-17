import asyncio
import json
import os
from unittest.mock import Mock
from uuid import uuid4

import nats
import pytest
from pydantic import ValidationError

from vehicle_detection.bootstrap.configuration.settings import Settings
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
    def test_rejection_is_stored_once_and_can_be_read_without_deleting_it(self):
        async def scenario():
            nc = await nats.connect(Settings().nats_url, connect_timeout=1)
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
                subscription = await js.pull_subscribe(subject, stream=stream, durable="test")
                await js.publish(subject, b"invalid-json")
                message = (await subscription.fetch(1, timeout=3))[0]

                # A rejection was stored, but its source message is still unacknowledged.
                with pytest.raises(ValidationError) as error:
                    DetectionEvent.model_validate_json(message.data)
                await dlq.publish(message, error.value)
                factory = Mock()
                await Consumer(factory, dlq).process(message)
                factory.assert_not_called()

                records = await read_recent(js, dlq.stream, 20)
                assert len(records) == 1
                record = json.loads(records[0])
                assert record["payload"] == "invalid-json"
                assert record["errors"]
                assert records == await read_recent(js, dlq.stream, 20)
                assert (await js.stream_info(dlq.stream)).state.messages == 1
            finally:
                for name in reversed(created):
                    await js.delete_stream(name)
                await nc.close()

        asyncio.run(scenario())
