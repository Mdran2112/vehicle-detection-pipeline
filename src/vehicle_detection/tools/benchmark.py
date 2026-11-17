"""Isolated, finite ingestion benchmark; does not use the production subject."""

import argparse
import asyncio
import json
import logging
import random
import runpy
from contextlib import asynccontextmanager
from pathlib import Path
from time import monotonic
from uuid import UUID, uuid4

import nats
from nats.js.api import AckPolicy, ConsumerConfig, StorageType
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from vehicle_detection.bootstrap.configuration.settings import Settings
from vehicle_detection.bootstrap.configuration.text_formatter import TextFormatter
from vehicle_detection.detection.application.ingest import IngestDetection
from vehicle_detection.detection.infrastructure.postgres.entity.detection import (
    DetectionEntity,
)
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)
from vehicle_detection.detection.interface.messaging.consumer import Consumer
from vehicle_detection.detection.interface.messaging.dead_letter_publisher import (
    DeadLetterPublisher,
)

logger = logging.getLogger(__name__)


async def run():
    handler = logging.StreamHandler()
    handler.setFormatter(TextFormatter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generator-dir", type=Path, default=Path("generator"))
    args = parser.parse_args()
    generator_dir = args.generator_dir.resolve()
    logger.info("Starting benchmark: rates=10,100,500 events/s, events_per_scenario=1000")
    logger.info("Loading generator from %s", generator_dir)
    generator = runpy.run_path(str(generator_dir / "event_generator.py"))
    build_vehicle_pool = generator["build_vehicle_pool"]
    generate_event = generator["generate_event"]
    cameras = json.loads((generator_dir / "cameras.json").read_text(encoding="utf-8"))
    settings = Settings()
    engine = create_async_engine(settings.database_url)
    sessions = async_sessionmaker(engine)
    logger.info("Connecting to NATS")
    nc = await nats.connect(settings.nats_url)
    logger.info("Connected to NATS")
    js = nc.jetstream()
    token = uuid4().hex
    stream, subject = f"BENCH_{token}", f"benchmark.{token}"
    ids = []
    task = None
    stop = asyncio.Event()
    created = False
    dlq_created = False
    try:
        await js.add_stream(name=stream, subjects=[subject], storage=StorageType.FILE)
        created = True
        logger.info("Created temporary stream=%s subject=%s", stream, subject)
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

        dead_letters = DeadLetterPublisher(js, f"{stream}_DLQ", f"{subject}.dlq")
        await dead_letters.ensure_stream()
        dlq_created = True
        task = asyncio.create_task(Consumer(factory, dead_letters).run(subscription, stop))
        logger.info("Benchmark consumer started")
        rng = random.Random(1234)
        vehicles = build_vehicle_pool(rng)
        for rate in (10, 100, 500):
            run_ids = []
            logger.info("Scenario starting: target_rate=%d events/s, events=1000", rate)
            started = monotonic()
            last_progress = started
            for index in range(1000):
                event = generate_event(rng, cameras, vehicles)
                identity = UUID(event["event_id"])
                ids.append(identity)
                run_ids.append(identity)
                await js.publish(subject, json.dumps(event).encode())
                await asyncio.sleep(max(0, started + (index + 1) / rate - monotonic()))
                now = monotonic()
                if now - last_progress >= 5:
                    logger.info(
                        "Publishing: target_rate=%d published=%d/1000 elapsed=%.2fs actual_rate=%.2f events/s",
                        rate,
                        index + 1,
                        now - started,
                        (index + 1) / (now - started),
                    )
                    last_progress = now
            published_at = monotonic()
            logger.info(
                "Publishing complete: target_rate=%d published=1000 elapsed=%.2fs actual_rate=%.2f events/s",
                rate,
                published_at - started,
                1000 / (published_at - started),
            )
            logger.info("Waiting for persistence: timeout=120s")
            last_progress = published_at
            count = 0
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
                    now = monotonic()
                    if now - last_progress >= 5:
                        logger.info(
                            "Waiting for persistence: target_rate=%d persisted=%d/1000 remaining=%d drain=%.2fs",
                            rate,
                            count,
                            1000 - count,
                            now - published_at,
                        )
                        last_progress = now
                    await asyncio.sleep(0.1)
            finished_at = monotonic()
            elapsed = finished_at - started
            drain_seconds = finished_at - published_at
            logger.info(
                "Scenario complete: target_rate=%d persisted=%d/1000 total=%.3fs drain=%.3fs",
                rate,
                count,
                elapsed,
                drain_seconds,
            )
            print(
                json.dumps(
                    {
                        "target_rate": rate,
                        "published": 1000,
                        "persisted": count,
                        "publish_rate": 1000 / (published_at - started),
                        "total_seconds": elapsed,
                        "drain_seconds": drain_seconds,
                    }
                ),
                flush=True,
            )
        logger.info("All benchmark scenarios completed successfully")
    except TimeoutError:
        logger.exception(
            "Benchmark timed out: stream=%s generated=%d; see last progress log for scenario status",
            stream,
            len(ids),
        )
        raise
    finally:
        logger.info("Cleaning up benchmark resources")
        stop.set()
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if dlq_created:
            await js.delete_stream(f"{stream}_DLQ")
        if created:
            logger.info("Deleting temporary stream=%s", stream)
            await js.delete_stream(stream)
        # logger.info("Deleting database rows for %d generated benchmark event IDs", len(ids))
        # async with sessions.begin() as session:
        #     await session.execute(delete(DetectionEntity).where(DetectionEntity.event_id.in_(ids)))
        await nc.close()
        await engine.dispose()
        logger.info("Cleanup complete; NATS and database connections closed")


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        logger.warning("Benchmark interrupted")
        raise SystemExit(130) from None
    except Exception:
        logger.exception("Benchmark failed")
        raise SystemExit(1) from None
