from vehicle_detection.detection.domain.detection import Detection
from vehicle_detection.detection.interface.messaging.event import DetectionEvent


class DetectionEventMapper:
    @staticmethod
    def to_domain(event: DetectionEvent) -> Detection:
        return Detection(
            event_id=event.event_id,
            schema_version=event.schema_version,
            detected_at=event.detected_at,
            camera_id=event.camera.camera_id,
            latitude=event.camera.latitude,
            longitude=event.camera.longitude,
            direction=event.camera.direction,
            plate=event.plate.text,
            plate_confidence=event.plate.confidence,
            vehicle_type=event.vehicle.type,
            brand=event.vehicle.brand,
            model=event.vehicle.model,
            color=event.vehicle.color,
            attributes_confidence=event.vehicle.attributes_confidence,
        )
