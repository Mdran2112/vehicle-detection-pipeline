import asyncio
import json
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import nats
from aiohttp import web
from nats.js.api import AckPolicy, ConsumerConfig, StorageType, StreamConfig
from nats.js.errors import NotFoundError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from vehicle_detection.bootstrap.configuration.settings import Settings
from vehicle_detection.detection.infrastructure.postgres.repositories.detection_repository import (
    PostgresDetectionRepository,
)
from vehicle_detection.detection.interface.messaging.consumer import Consumer
from vehicle_detection.detection.application.ingest import IngestDetection


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        data = {
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
            "timestamp": self.formatTime(record),
        }
        for field in ("event_id", "result", "errors"):
            if hasattr(record, field):
                data[field] = getattr(record, field)
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, default=str)


async def run() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    settings = Settings()
    engine = create_async_engine(
        settings.database_url,
        pool_size=2,
        max_overflow=0,
        connect_args={"connect_timeout": 5, "options": "-c statement_timeout=10000"},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    nc = nats.NATS()
    runner: web.AppRunner | None = None
    worker: asyncio.Task[None] | None = None
    waiter: asyncio.Task[bool] | None = None
    try:
        async with asyncio.timeout(10):
            await nc.connect(settings.nats_url, max_reconnect_attempts=-1)
        async with engine.connect() as connection:
            await connection.execute(text("SELECT id FROM vehicle_detections LIMIT 0"))
        js = nc.jetstream()
        try:
            await js.stream_info(settings.stream)
        except NotFoundError:
            await js.add_stream(
                config=StreamConfig(
                    name=settings.stream,
                    subjects=[settings.subject],
                    storage=StorageType.FILE,
                    max_age=86400,
                    max_bytes=1024 * 1024 * 1024,
                )
            )
        subscription = await js.pull_subscribe(
            settings.subject,
            durable=settings.durable,
            stream=settings.stream,
            config=ConsumerConfig(ack_policy=AckPolicy.EXPLICIT, ack_wait=60, max_ack_pending=1),
        )

        @asynccontextmanager
        async def service_factory() -> AsyncIterator[IngestDetection]:
            async with sessions() as session:
                yield IngestDetection(PostgresDetectionRepository(session), session)

        consumer = Consumer(service_factory, retry_seconds=settings.retry_seconds)
        worker = asyncio.create_task(consumer.run(subscription, stop))

        async def live(request: web.Request) -> web.Response:
            return web.json_response({"status": "alive"})

        async def ready(request: web.Request) -> web.Response:
            healthy = (
                nc.is_connected and worker is not None and not worker.done() and not stop.is_set()
            )
            try:
                async with asyncio.timeout(2), engine.connect() as connection:
                    await connection.execute(text("SELECT 1"))
            except Exception:
                healthy = False
            return web.json_response({"ready": healthy}, status=200 if healthy else 503)

        app = web.Application()
        app.add_routes(
            [
                web.get("/health/live", live),
                web.get("/health/ready", ready),
            ]
        )
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", settings.http_port).start()
        waiter = asyncio.create_task(stop.wait())
        await asyncio.wait([worker, waiter], return_when=asyncio.FIRST_COMPLETED)
        stop.set()
        await asyncio.wait_for(worker, timeout=30)
    finally:
        stop.set()
        if waiter is not None:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        if worker is not None:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        if runner is not None:
            await runner.cleanup()
        await nc.close()
        await engine.dispose()
