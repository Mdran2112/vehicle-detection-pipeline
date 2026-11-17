import asyncio
from dataclasses import asdict
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.dialects import postgresql

from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.infrastructure.postgres.mappers.detection_mapper import (
    DetectionMapper,
)
from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
    DetectionEntity,
)
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)


class TestPersistence:
    def test_mapping_preserves_snapshot(self, event):
        entity = DetectionMapper.to_entity(event)
        for field, value in asdict(event).items():
            assert getattr(entity, field) == value
        assert entity.id is None
        assert entity.ingested_at is None

    @pytest.mark.parametrize("identity,expected", [(42, PersistenceResult.INSERTED), (None, PersistenceResult.DUPLICATE)])
    def test_insert_targets_event_id_without_overwriting(self, event, identity, expected):
        session = AsyncMock()
        session.scalar.return_value = identity
        assert asyncio.run(PostgresDetectionRepository(session).insert(event)) == expected
        statement = session.scalar.call_args.args[0]
        compiled = str(statement.compile(dialect=postgresql.dialect()))
        assert "ON CONFLICT (event_id) DO NOTHING" in compiled
        assert "RETURNING vehicle_detections.id" in compiled
        session.commit.assert_not_awaited()

    def test_database_identity_is_separate_from_event_id(self):
        table = DetectionEntity.__table__
        assert [column.name for column in table.primary_key] == ["id"]
        assert table.c.id.identity.always
        assert table.c.event_id.unique
        assert not table.c.event_id.nullable
