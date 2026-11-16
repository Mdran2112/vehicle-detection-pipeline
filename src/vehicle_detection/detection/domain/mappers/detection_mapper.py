from dataclasses import asdict

from vehicle_detection.detection.domain.detection import Detection
from vehicle_detection.detection.infrastructure.postgres.entity.detection import DetectionEntity


class DetectionMapper:
    @staticmethod
    def to_entity(detection: Detection) -> DetectionEntity:
        return DetectionEntity(**asdict(detection))
