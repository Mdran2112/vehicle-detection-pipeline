import asyncio
import base64
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nats.js.errors import NotFoundError
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.tools.dlq import read_recent


class TestDlq:
    @pytest.mark.parametrize("payload", [b"\xff\xfe", b'{"event_id":'])
    def test_published_rejection_preserves_original_payload(self, payload):
        message = SimpleNamespace(
            data=payload,
            subject="camera.events.vehicle",
            metadata=SimpleNamespace(stream="SOURCE", sequence=SimpleNamespace(stream=42)),
        )
        js = AsyncMock()
        with pytest.raises(ValidationError) as error:
            DetectionEvent.model_validate_json(payload)

        asyncio.run(DeadLetterPublisher(js, "DLQ", "dlq").publish(message, error.value))

        js.publish.assert_awaited_once()
        args, kwargs = js.publish.await_args
        assert args[0] == "dlq"
        record = json.loads(args[1])
        restored = (
            record["payload"].encode("utf-8")
            if record["payload_encoding"] == "utf-8"
            else base64.b64decode(record["payload"], validate=True)
        )
        assert restored == payload
        assert record["errors"]
        assert kwargs["headers"] == {"Nats-Msg-Id": "SOURCE:42"}

    def test_reader_returns_latest_records_skipping_gaps(self):
        js = AsyncMock()
        js.stream_info.return_value = SimpleNamespace(
            state=SimpleNamespace(last_seq=4, first_seq=1)
        )
        records = {1: b"one", 2: b"two", 4: b"four"}

        async def get_msg(stream, seq):
            if seq not in records:
                raise NotFoundError()
            return SimpleNamespace(data=records[seq])

        js.get_msg.side_effect = get_msg
        assert asyncio.run(read_recent(js, "DLQ", 2)) == [b"four", b"two"]

    def test_reader_returns_no_records_for_empty_stream(self):
        js = AsyncMock()
        js.stream_info.return_value = SimpleNamespace(
            state=SimpleNamespace(last_seq=0, first_seq=0)
        )
        assert asyncio.run(read_recent(js, "DLQ", 20)) == []
