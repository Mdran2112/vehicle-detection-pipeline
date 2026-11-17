"""Lifecycle and operational endpoint tests without opening sockets."""

import asyncio
import logging
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("nats")
pytest.importorskip("aiohttp")

from vehicle_detection.bootstrap import runtime
from vehicle_detection.bootstrap.configuration.text_formatter import TextFormatter


class TestRuntime:
    def test_text_logging(self):
        record = logging.LogRecord("test", logging.INFO, "", 0, "processed", (), None)
        record.event_id = "some-id"
        formatted = TextFormatter().format(record)
        assert " | INFO | test | processed | event_id=some-id" in formatted

    @pytest.mark.parametrize("database_healthy", [True, False])
    def test_readiness_and_cleanup(self, monkeypatch, database_healthy):
        nc = Mock()
        nc.connect = AsyncMock()
        nc.close = AsyncMock()
        nc.is_connected = True
        js = AsyncMock()
        nc.jetstream.return_value = js
        engine = Mock()
        engine.dispose = AsyncMock()
        connection = AsyncMock()
        health_check = False

        @asynccontextmanager
        async def connect():
            if health_check and not database_healthy:
                raise RuntimeError("database unavailable")
            yield connection

        engine.connect = connect
        monkeypatch.setattr(runtime.nats, "NATS", lambda: nc)
        monkeypatch.setattr(runtime, "create_async_engine", lambda *args, **kwargs: engine)
        monkeypatch.setattr(runtime, "async_sessionmaker", lambda *args, **kwargs: Mock())
        monkeypatch.setattr(runtime.DeadLetterPublisher, "ensure_stream", AsyncMock())
        stops = []

        async def consume(self, subscription, stop):
            stops.append(stop)
            await stop.wait()

        monkeypatch.setattr(runtime.Consumer, "run", consume)
        runners = []

        class Runner:
            def __init__(self, app):
                self.app = app
                self.setup = AsyncMock()
                self.cleanup = AsyncMock()
                runners.append(self)

        class Site:
            def __init__(self, runner, *args):
                self.runner = runner

            async def start(self):
                nonlocal health_check
                await asyncio.sleep(0)
                health_check = True
                handlers = {
                    route.resource.canonical: route.handler
                    for route in self.runner.app.router.routes()
                }
                assert (await handlers["/health/live"](Mock())).status == 200
                ready = await handlers["/health/ready"](Mock())
                assert ready.status == (200 if database_healthy else 503)
                stops[0].set()

        monkeypatch.setattr(runtime.web, "AppRunner", Runner)
        monkeypatch.setattr(runtime.web, "TCPSite", Site)

        async def scenario():
            loop = asyncio.get_running_loop()
            monkeypatch.setattr(loop, "add_signal_handler", Mock())
            await runtime.run()

        asyncio.run(scenario())
        nc.close.assert_awaited_once()
        engine.dispose.assert_awaited_once()
        runners[0].cleanup.assert_awaited_once()
        js.pull_subscribe.assert_awaited_once()
