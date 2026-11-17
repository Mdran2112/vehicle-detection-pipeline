import json

import pytest
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)


class TestContract:
    @pytest.mark.parametrize("version", [1, 2])
    def test_valid_event_preserves_detection_data(self, payload, version):
        payload["schema_version"] = version
        detection = DetectionEventMapper.to_domain(
            DetectionEvent.model_validate_json(json.dumps(payload))
        )
        assert str(detection.event_id) == payload["event_id"]
        assert detection.schema_version == version
        assert detection.camera_id == "CAM_001"
        assert detection.plate == "AB123CD"
        assert detection.plate_confidence == 0.95
        assert detection.brand == "Toyota"

    @pytest.mark.parametrize(
        "field,value",
        [
            ("event_id", "invalid"),
            ("schema_version", 0),
            ("detected_at", "2026-01-01T00:00:00"),
            ("unexpected", True),
        ],
    )
    def test_rejects_invalid_event(self, payload, field, value):
        payload[field] = value
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))

    @pytest.mark.parametrize(
        "group,field,value",
        [
            ("camera", "latitude", 91),
            ("plate", "confidence", 1.1),
            ("plate", "text", ""),
        ],
    )
    def test_rejects_invalid_detection_data(self, payload, group, field, value):
        payload[group][field] = value
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))

    def test_rejects_missing_camera(self, payload):
        del payload["camera"]
        with pytest.raises(ValidationError):
            DetectionEvent.model_validate_json(json.dumps(payload))
