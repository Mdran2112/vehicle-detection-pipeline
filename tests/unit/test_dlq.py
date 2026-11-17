import asyncio
import base64
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nats.js.errors import NotFoundError
from pydantic import ValidationError

from vehicle_detection.bootstrap.configuration.settings import Settings
from vehicle_detection.detection.interface.messaging.consumer import Consumer
from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)
from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.detection.interface.messaging.mappers.rejected_event_mapper import (
    RejectedEventMapper,
)
from vehicle_detection.tools.dlq import read_recent


def invalid_message(payload=b"\xff\xfe"):
    message = AsyncMock()
    message.data = payload
    message.subject = "camera.events.vehicle"
    message.metadata = SimpleNamespace(stream="SOURCE", sequence=SimpleNamespace(stream=42))
    try:
        DetectionEvent.model_validate_json(payload)
    except ValidationError as error:
        return message, error
    raise AssertionError("Expected invalid payload")


class TestRejectedEvent:
    @pytest.mark.parametrize(
        "payload,encoding",
        [
            (b"\xff\xfe", "base64"),
            (b"text\xc3", "base64"),
            (b'{"event_id":', "utf-8"),
            ('{"extra": "cámara 🚗"}'.encode(), "utf-8"),
            (b'"quotes"\r\n\t\x00', "utf-8"),
            (b"", "utf-8"),
        ],
    )
    def test_original_bytes_and_stable_identity(self, payload, encoding):
        message, error = invalid_message(payload)
        rejection = RejectedEventMapper.from_message(message, error)
        record = json.loads(rejection.model_dump_json())
        assert "schema_version" not in record
        assert record["payload_encoding"] == encoding
        assert "payload_base64" not in record
        restored = (
            record["payload"].encode("utf-8")
            if encoding == "utf-8"
            else base64.b64decode(record["payload"], validate=True)
        )
        assert restored == payload
        assert rejection.rejection_id == "SOURCE:42"
        assert rejection.source_subject == message.subject
        assert rejection.rejected_at.utcoffset().total_seconds() == 0
        assert json.loads(rejection.model_dump_json())["errors"]

    def test_validator_exception_context_is_serializable(self, payload):
        payload["detected_at"] = "2026-01-01T00:00:00"
        message, error = invalid_message(json.dumps(payload).encode())
        rejection = RejectedEventMapper.from_message(message, error)
        assert json.loads(rejection.model_dump_json())["errors"][0]["code"] == "value_error"


class TestDeadLetterPublisher:
    @pytest.mark.parametrize("payload,encoding", [(b"\xff\xfe", "base64"), (b"{}", "utf-8")])
    def test_publishes_with_confirmation_and_deduplication_key(self, payload, encoding):
        js = AsyncMock()
        publisher = DeadLetterPublisher(js, "DLQ", "dlq")
        message, error = invalid_message(payload)
        assert asyncio.run(publisher.publish(message, error)) == "SOURCE:42"
        args, kwargs = js.publish.call_args
        assert args[0] == "dlq"
        record = json.loads(args[1])
        assert "schema_version" not in record
        assert record["payload_encoding"] == encoding
        restored = (
            record["payload"].encode("utf-8")
            if encoding == "utf-8"
            else base64.b64decode(record["payload"], validate=True)
        )
        assert restored == message.data
        assert kwargs["headers"] == {"Nats-Msg-Id": "SOURCE:42"}
        assert kwargs["stream"] == "DLQ"
        js.publish.assert_awaited_once()

    def test_create_stream(self):
        js = AsyncMock()
        js.stream_info.side_effect = NotFoundError()
        publisher = DeadLetterPublisher(js, "DLQ", "dlq")
        asyncio.run(publisher.ensure_stream())
        js.add_stream.assert_awaited_once_with(config=publisher.config)

    def test_matching_stream_is_not_modified(self):
        js = AsyncMock()
        publisher = DeadLetterPublisher(js, "DLQ", "dlq")
        js.stream_info.return_value = SimpleNamespace(config=publisher.config)
        asyncio.run(publisher.ensure_stream())
        js.add_stream.assert_not_called()
        js.update_stream.assert_not_called()

    @pytest.mark.parametrize(
        "field,value",
        [
            ("max_bytes", 1),
            ("subjects", ["other"]),
            ("no_ack", True),
            ("sealed", True),
        ],
    )
    def test_incompatible_stream_fails_without_changes(self, field, value):
        js = AsyncMock()
        publisher = DeadLetterPublisher(js, "DLQ", "dlq")
        from dataclasses import replace

        js.stream_info.return_value = SimpleNamespace(
            config=replace(publisher.config, **{field: value})
        )
        with pytest.raises(ValueError, match="DLQ stream"):
            asyncio.run(publisher.ensure_stream())
        js.add_stream.assert_not_called()
        js.update_stream.assert_not_called()
        js.delete_stream.assert_not_called()


class TestRejectionDelivery:
    def test_publish_finishes_before_ack(self):
        message, _ = invalid_message()
        publisher = AsyncMock()
        order = []

        async def publish(*args):
            order.append("stored")
            return "SOURCE:42"

        async def ack():
            order.append("ack")

        publisher.publish.side_effect = publish
        message.ack.side_effect = ack
        factory = Mock()
        asyncio.run(Consumer(factory, publisher).process(message))
        assert order == ["stored", "ack"]
        factory.assert_not_called()

    @pytest.mark.parametrize("failure", [TimeoutError(), RuntimeError("payload too large")])
    def test_publish_failure_does_not_ack(self, failure):
        message, _ = invalid_message()
        publisher = AsyncMock()
        publisher.publish.side_effect = failure
        asyncio.run(Consumer(Mock(), publisher, retry_seconds=0.001).process(message))
        message.ack.assert_not_awaited()
        message.nak.assert_awaited_once_with(delay=0.001)

    def test_nak_failure_propagates_without_ack(self):
        message, _ = invalid_message()
        publisher = AsyncMock()
        publisher.publish.side_effect = TimeoutError()
        message.nak.side_effect = ConnectionError()
        with pytest.raises(ConnectionError):
            asyncio.run(Consumer(Mock(), publisher).process(message))
        message.ack.assert_not_awaited()


class TestDlqSettings:
    @pytest.mark.parametrize(
        "overrides",
        [
            {"dlq_stream": "VEHICLE_DETECTIONS"},
            {"dlq_subject": "camera.events.vehicle"},
            {"dlq_subject": "camera.>"},
            {"subject": "camera.*"},
            {"dlq_subject": "a..b"},
            {"dlq_max_age_seconds": 0},
            {"dlq_max_bytes": 0},
        ],
    )
    def test_invalid_configuration(self, overrides):
        with pytest.raises(ValidationError):
            Settings(**overrides)


class TestDlqReader:
    def test_reads_newest_records_without_consumer(self):
        js = AsyncMock()
        js.stream_info.return_value = SimpleNamespace(
            state=SimpleNamespace(last_seq=4, first_seq=1)
        )
        js.get_msg.side_effect = [
            SimpleNamespace(data=b"four"),
            NotFoundError(),
            SimpleNamespace(data=b"two"),
        ]
        assert asyncio.run(read_recent(js, "DLQ", 2)) == [b"four", b"two"]
        assert [call.kwargs["seq"] for call in js.get_msg.call_args_list] == [4, 3, 2]
        js.pull_subscribe.assert_not_called()
        js.delete_msg.assert_not_called()

    def test_empty_stream(self):
        js = AsyncMock()
        js.stream_info.return_value = SimpleNamespace(
            state=SimpleNamespace(last_seq=0, first_seq=0)
        )
        assert asyncio.run(read_recent(js, "DLQ", 20)) == []
        js.get_msg.assert_not_called()
