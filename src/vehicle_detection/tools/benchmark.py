"""Isolated, finite ingestion benchmark; does not use the production subject."""

import argparse
import asyncio
import json
import random
import runpy
from contextlib import asynccontextmanager
from pathlib import Path
from time import monotonic
from uuid import uuid4

import nats
from nats.js.api import AckPolicy, ConsumerConfig, StorageType
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from vehicle_detection.bootstrap.configuration.settings import Settings
from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
    DetectionEntity,
)
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)
from vehicle_detection.detection.interface.messaging.consumer import Consumer
from vehicle_detection.detection.application.ingest import IngestDetection


async def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generator-dir", type=Path, default=Path("generator"))
    args = parser.parse_args()
    generator_dir = args.generator_dir.resolve()
    generator = runpy.run_path(str(generator_dir / "event_generator.py"))
    build_vehicle_pool = generator["build_vehicle_pool"]
    generate_event = generator["generate_event"]
    cameras = json.loads((generator_dir / "cameras.json").read_text(encoding="utf-8"))
    settings = Settings()
    engine = create_async_engine(settings.database_url)
    sessions = async_sessionmaker(engine)
    nc = await nats.connect(settings.nats_url)
    js = nc.jetstream()
    token = uuid4().hex
    stream, subject = f"BENCH_{token}", f"benchmark.{token}"
    ids = []
    task = None
    stop = asyncio.Event()
    created = False
    try:
        await js.add_stream(name=stream, subjects=[subject], storage=StorageType.FILE)
        created = True
        subscription = await js.pull_subscribe(
            subject,
            durable="benchmark",
            stream=stream,
            config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=60, max_ack_pending=1),
        )

        @asynccontextmanager
        async def factory():
            async with sessions() as session:
                yield IngestDetection(PostgresDetectionRepository(session), session)

        task = asyncio.create_task(Consumer(factory).run(subscription, stop))
        rng = random.Random(1234)
        vehicles = build_vehicle_pool(rng)
        for rate in (10, 100, 500):
            run_ids = []
            started = monotonic()
            for index in range(1000):
                event = generate_event(rng, cameras, vehicles)
                from uuid import UUID

                identity = UUID(event["event_id"])
                ids.append(identity)
                run_ids.append(identity)
                await js.publish(subject, json.dumps(event).encode())
                await asyncio.sleep(max(0, started + (index + 1) / rate - monotonic()))
            published_at = monotonic()
            async with asyncio.timeout(120):
                while True:
                    if task.done():
                        await task
                    async with sessions() as session:
                        count = await session.scalar(
                            select(func.count())
                            .select_from(DetectionEntity)
                            .where(DetectionEntity.event_id.in_(run_ids))
                        )
                    if count == 1000:
                        break
                    await asyncio.sleep(0.1)
            elapsed = monotonic() - started
            print(
                json.dumps(
                    {
                        "target_rate": rate,
                        "published": 1000,
                        "persisted": count,
                        "publish_rate": 1000 / (published_at - started),
                        "total_seconds": elapsed,
                        "drain_seconds": monotonic() - published_at,
                    }
                )
            )
    finally:
        stop.set()
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if created:
            await js.delete_stream(stream)
        async with sessions.begin() as session:
            await session.execute(delete(DetectionEntity).where(DetectionEntity.event_id.in_(ids)))
        await nc.close()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run())
