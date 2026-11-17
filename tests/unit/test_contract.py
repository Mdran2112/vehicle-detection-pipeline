import json
from dataclasses import FrozenInstanceError

import pytest
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)


class TestContract:
    def test_valid_mapping(self, payload):
        detection = DetectionEventMapper.to_domain(
            DetectionEvent.model_validate_json(json.dumps(payload))
        )
        assert str(detection.event_id) == payload["event_id"]
        assert detection.camera_id == "CAM_001"
        assert detection.plate_confidence == 0.95
        with pytest.raises(FrozenInstanceError):
            detection.color = "blue"

    @pytest.mark.parametrize(
        "field,value",
        [
            ("event_id", "invalid"),
            ("schema_version", 2),
            ("schema_version", True),
            ("schema_version", "1"),
            ("detected_at", "2026-01-01T00:00:00"),
            ("detected_at", "2026-01-01T00:00:00+03:00"),
        ],
    )
    def test_invalid_root(self, payload, field, value):
        payload[field] = value
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))

    @pytest.mark.parametrize(
        "group,field,value",
        [
            ("camera", "latitude", 91),
            ("camera", "longitude", -181),
            ("camera", "direction", "NE"),
            ("camera", "camera_id", " "),
            ("plate", "confidence", -0.1),
            ("plate", "confidence", 1.1),
            ("plate", "confidence", "0.9"),
            ("plate", "confidence", float("nan")),
            ("plate", "text", ""),
            ("vehicle", "attributes_confidence", float("inf")),
        ],
    )
    def test_invalid_nested(self, payload, group, field, value):
        payload[group][field] = value
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))

    def test_missing_field(self, payload):
        del payload["camera"]
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))

    def test_additional_fields(self, payload):
        payload["future"] = True
        payload["camera"]["future"] = 42
        assert DetectionEvent.model_validate_json(json.dumps(payload)).schema_version == 1
