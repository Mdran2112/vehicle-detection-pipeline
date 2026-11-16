from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.domain.detection import Detection
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)


@dataclass(slots=True)
class IngestDetection:
    repository: PostgresDetectionRepository
    transaction: AsyncSession

    async def execute(self, detection: Detection) -> PersistenceResult:
        try:
            result = await self.repository.insert(detection)
            await self.transaction.commit()
            return result
        except BaseException:
            await self.transaction.rollback()
            raise
