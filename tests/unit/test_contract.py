import json
from dataclasses import FrozenInstanceError

import pytest
from pydantic import ValidationError

from vehicle_detection.detection.interface.messaging.event import DetectionEvent
from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)


class TestContract:
    @pytest.mark.parametrize("version", [1, 2, 42])
    def test_valid_mapping(self, payload, version):
        payload["schema_version"] = version
        detection = DetectionEventMapper.to_domain(
            DetectionEvent.model_validate_json(json.dumps(payload))
        )
        assert str(detection.event_id) == payload["event_id"]
        assert detection.schema_version == version
        assert detection.camera_id == "CAM_001"
        assert detection.plate_confidence == 0.95
        with pytest.raises(FrozenInstanceError):
            detection.color = "blue"

    @pytest.mark.parametrize(
        "field,value",
        [
            ("event_id", "invalid"),
            ("schema_version", 0),
            ("schema_version", -1),
            ("schema_version", 1.5),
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

    @pytest.mark.parametrize("group", [None, "camera", "plate", "vehicle"])
    def test_additional_fields_are_rejected(self, payload, group):
        target = payload if group is None else payload[group]
        target["future"] = True
        with pytest.raises(ValidationError) as error:
            DetectionEvent.model_validate_json(json.dumps(payload))
        assert error.value.errors()[0]["type"] == "extra_forbidden"
        assert error.value.errors()[0]["loc"] == (
            ("future",) if group is None else (group, "future")
        )
