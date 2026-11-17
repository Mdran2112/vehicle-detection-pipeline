import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from vehicle_detection.detection.interface.messaging.mappers.detection_event_mapper import (
    DetectionEventMapper,
)
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)
from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_INTEGRATION") != "1",
        reason="Set RUN_INTEGRATION=1 with migrated services",
    ),
]


class TestPostgres:
    @pytest.mark.parametrize("version", [1, 2])
    def test_concurrent_idempotency_and_identity(self, event, version):
        event = replace(event, schema_version=version)
        async def scenario():
            from sqlalchemy import delete, select
            from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

            from vehicle_detection.bootstrap.configuration.settings import Settings
            from vehicle_detection.detection.application.ingest import IngestDetection
            from vehicle_detection.detection.domain.persistence_result import PersistenceResult
            from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
                DetectionEntity,
            )

            engine = create_async_engine(Settings().database_url)
            sessions = async_sessionmaker(engine)

            async def ingest():
                async with sessions() as session:
                    return await IngestDetection(
                        PostgresDetectionRepository(session), session
                    ).execute(event)

            try:
                results = await asyncio.gather(ingest(), ingest())
                assert sorted(results) == sorted(
                    [PersistenceResult.INSERTED, PersistenceResult.DUPLICATE]
                )
                async with sessions() as session:
                    entity = (
                        await session.scalars(
                            select(DetectionEntity).where(
                                DetectionEntity.event_id == event.event_id
                            )
                        )
                    ).one()
                    assert entity.id > 0
                    from dataclasses import asdict

                    for field, value in asdict(event).items():
                        assert getattr(entity, field) == value
                    assert entity.ingested_at.utcoffset().total_seconds() == 0
                async with sessions() as session:
                    await session.execute(
                        delete(DetectionEntity).where(DetectionEntity.event_id == event.event_id)
                    )
                    await session.rollback()
                async with sessions() as session:
                    assert (
                        await session.scalar(
                            select(DetectionEntity.id).where(
                                DetectionEntity.event_id == event.event_id
                            )
                        )
                        is not None
                    )
            finally:
                async with sessions.begin() as session:
                    await session.execute(
                        delete(DetectionEntity).where(DetectionEntity.event_id == event.event_id)
                    )
                await engine.dispose()

        asyncio.run(scenario())


class TestNatsPipeline:
    def test_commit_without_ack_is_redelivered_and_deduplicated(self, payload):
        async def scenario():
            import nats
            from nats.js.api import AckPolicy, ConsumerConfig
            from sqlalchemy import delete, func, select
            from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

            from vehicle_detection.bootstrap.configuration.settings import Settings
            from vehicle_detection.detection.application.ingest import IngestDetection
            from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
                DetectionEntity,
            )
            from vehicle_detection.detection.interface.messaging.consumer import Consumer
            from vehicle_detection.detection.interface.messaging.event import DetectionEvent

            settings = Settings()
            engine = create_async_engine(settings.database_url)
            sessions = async_sessionmaker(engine)
            nc = await nats.connect(settings.nats_url)
            token = uuid4().hex
            stream, subject = f"TEST_{token}", f"test.{token}"
            event = DetectionEventMapper.to_domain(
                DetectionEvent.model_validate_json(json.dumps(payload))
            )
            js = nc.jetstream()
            try:
                await js.add_stream(name=stream, subjects=[subject])
                subscription = await js.pull_subscribe(
                    subject,
                    durable="test",
                    stream=stream,
                    config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=0.5),
                )
                await js.publish(subject, json.dumps(payload).encode())
                first = (await subscription.fetch(1, timeout=3))[0]
                async with sessions() as session:
                    await IngestDetection(PostgresDetectionRepository(session), session).execute(
                        event
                    )
                # Simulate loss of the process after commit, before acknowledgment.
                await nc.close()
                nc = await nats.connect(settings.nats_url)
                js = nc.jetstream()
                subscription = await js.pull_subscribe(subject, durable="test", stream=stream)
                second = (await subscription.fetch(1, timeout=5))[0]
                assert second.metadata.num_delivered >= 2
                assert first.data == second.data

                @asynccontextmanager
                async def factory():
                    async with sessions() as session:
                        yield IngestDetection(PostgresDetectionRepository(session), session)

                dead_letters = DeadLetterPublisher(js, f"{stream}_DLQ", f"{subject}.dlq")
                await dead_letters.ensure_stream()
                consumer = Consumer(factory, dead_letters)
                await consumer.process(second)
                await js.publish(subject, b"invalid-json")
                await consumer.process((await subscription.fetch(1, timeout=3))[0])
                async with sessions() as session:
                    assert (
                        await session.scalar(
                            select(func.count())
                            .select_from(DetectionEntity)
                            .where(DetectionEntity.event_id == event.event_id)
                        )
                        == 1
                    )
            finally:
                await js.delete_stream(f"{stream}_DLQ")
                await js.delete_stream(stream)
                await nc.close()
                async with sessions.begin() as session:
                    await session.execute(
                        delete(DetectionEntity).where(DetectionEntity.event_id == event.event_id)
                    )
                await engine.dispose()

        asyncio.run(scenario())


class TestDatabaseRecovery:
    def test_unavailable_database_then_retry(self, payload):
        async def scenario():
            from sqlalchemy import delete, select
            from sqlalchemy.engine import make_url
            from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

            from vehicle_detection.bootstrap.configuration.settings import Settings
            from vehicle_detection.detection.application.ingest import IngestDetection
            from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
                DetectionEntity,
            )
            from vehicle_detection.detection.interface.messaging.consumer import Consumer
            from vehicle_detection.detection.interface.messaging.event import DetectionEvent

            settings = Settings()
            engine = create_async_engine(settings.database_url)
            # Port zero cannot host PostgreSQL: exercise a real driver connection failure.
            unavailable = create_async_engine(
                make_url(settings.database_url).set(port=0),
                connect_args={"connect_timeout": 1},
            )
            sessions = async_sessionmaker(engine)
            broken_sessions = async_sessionmaker(unavailable)
            use_broken = True
            event = DetectionEventMapper.to_domain(
                DetectionEvent.model_validate_json(json.dumps(payload))
            )

            @asynccontextmanager
            async def factory():
                async with (broken_sessions if use_broken else sessions)() as session:
                    yield IngestDetection(PostgresDetectionRepository(session), session)

            message = AsyncMock()
            message.data = json.dumps(payload).encode()
            consumer = Consumer(factory, AsyncMock(), retry_seconds=0.001)
            try:
                await consumer.process(message)
                message.nak.assert_awaited_once()
                message.ack.assert_not_awaited()
                use_broken = False
                await consumer.process(message)
                message.ack.assert_awaited_once()
                async with sessions() as session:
                    assert (
                        await session.scalar(
                            select(DetectionEntity.id).where(
                                DetectionEntity.event_id == event.event_id
                            )
                        )
                        is not None
                    )
            finally:
                async with sessions.begin() as session:
                    await session.execute(
                        delete(DetectionEntity).where(DetectionEntity.event_id == event.event_id)
                    )
                await unavailable.dispose()
                await engine.dispose()

        asyncio.run(scenario())
