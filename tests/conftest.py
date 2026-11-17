import json
from uuid import uuid4

import pytest

from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)


@pytest.fixture
def payload():
    return {
        "event_id": str(uuid4()),
        "schema_version": 1,
        "detected_at": "2026-08-17T21:14:53.281Z",
        "camera": {"camera_id": "CAM_001", "latitude": -34.6, "longitude": -58.4, "direction": "N"},
        "plate": {"text": "AB123CD", "confidence": 0.95},
        "vehicle": {
            "type": "car",
            "brand": "Toyota",
            "model": "Corolla",
            "color": "white",
            "attributes_confidence": 0.9,
        },
    }


@pytest.fixture
def event(payload):
    from vehicle_detection.detection.interface.messaging.event import DetectionEvent

    return DetectionEventMapper.to_domain(DetectionEvent.model_validate_json(json.dumps(payload)))
