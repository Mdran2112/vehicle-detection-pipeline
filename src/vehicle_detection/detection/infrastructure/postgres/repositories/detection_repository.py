from dataclasses import asdict

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.domain.detection import Detection
from vehicle_detection.detection.infrastructure.postgres.mappers.detection_mapper import DetectionMapper
from vehicle_detection.detection.infrastructure.postgres.entity.detection import DetectionEntity


class PostgresDetectionRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def insert(self, detection: Detection) -> PersistenceResult:
        entity = DetectionMapper.to_entity(detection)
        values = {field: getattr(entity, field) for field in asdict(detection)}
        statement = (
            insert(DetectionEntity)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["event_id"])
            .returning(DetectionEntity.id)
        )
        identity = await self.session.scalar(statement)
        return PersistenceResult.INSERTED if identity is not None else PersistenceResult.DUPLICATE
