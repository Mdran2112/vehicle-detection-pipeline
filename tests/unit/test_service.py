import asyncio
from unittest.mock import AsyncMock

import pytest

from vehicle_detection.detection.domain.persistence_result import PersistenceResult
from vehicle_detection.detection.application.ingest import IngestDetection


class TestIngestDetection:
    @pytest.mark.parametrize("result", list(PersistenceResult))
    def test_commits(self, event, result):
        repository, transaction = AsyncMock(), AsyncMock()
        repository.insert.return_value = result
        assert asyncio.run(IngestDetection(repository, transaction).execute(event)) == result
        repository.insert.assert_awaited_once_with(event)
        transaction.commit.assert_awaited_once()
        transaction.rollback.assert_not_awaited()

    @pytest.mark.parametrize("failure", ["insert", "commit"])
    def test_rolls_back(self, event, failure):
        repository, transaction = AsyncMock(), AsyncMock()
        target = repository.insert if failure == "insert" else transaction.commit
        target.side_effect = RuntimeError("failure")
        with pytest.raises(RuntimeError):
            asyncio.run(IngestDetection(repository, transaction).execute(event))
        transaction.rollback.assert_awaited_once()
