#!/usr/bin/env python3
"""Publish invalid detections to exercise the application's DLQ handling."""

import argparse
import asyncio
import json
import random
from pathlib import Path

import nats
from nats.errors import Error as NatsError

from event_generator import (
    DEFAULT_NATS_URL,
    DEFAULT_SUBJECT,
    build_vehicle_pool,
    generate_event,
)


def build_invalid_events() -> dict[str, bytes]:
    rng = random.Random()
    cameras = json.loads(Path(__file__).with_name("cameras.json").read_text())
    event = generate_event(rng, cameras, build_vehicle_pool(rng, size=1))
    variants = {
        "invalid-uuid": {**event, "event_id": "not-a-uuid"},
        "missing-field": {key: value for key, value in event.items() if key != "camera"},
        "invalid-confidence": {**event, "plate": {**event["plate"], "confidence": 1.5}},
        "invalid-schema": {**event, "schema_version": 0},
        "extra-field": {**event, "unexpected_field": True},
    }
    return {
        "invalid-json": b'{"event_id":',
        "invalid-utf8": b"\xff\xfe",
        **{name: json.dumps(payload).encode("utf-8") for name, payload in variants.items()},
    }


async def main() -> None:
    events = build_invalid_events()
    parser = argparse.ArgumentParser(
        description="Publish invalid events to the source subject for DLQ testing."
    )
    parser.add_argument("--nats-url", default=DEFAULT_NATS_URL)
    parser.add_argument("--subject", default=DEFAULT_SUBJECT)
    parser.add_argument(
        "--case", choices=["all", *events], default="all",
        help="Invalid event to send; defaults to one event per case.",
    )
    args = parser.parse_args()
    selected = events if args.case == "all" else {args.case: events[args.case]}

    nc = None
    try:
        nc = await asyncio.wait_for(
            nats.connect(args.nats_url, connect_timeout=5, allow_reconnect=False), timeout=5
        )
        js = nc.jetstream()
        for name, payload in selected.items():
            ack = await js.publish(args.subject, payload, timeout=5)
            print(f"Published {name}: subject={args.subject} stream={ack.stream} seq={ack.seq}")
    except (NatsError, TimeoutError, OSError) as error:
        raise SystemExit(
            f"Publication failed ({type(error).__name__}: {error}). "
            "Check NATS and start the app to create the source stream (make up)."
        ) from None
    finally:
        if nc is not None:
            await nc.close()

    print(f"Published {len(selected)} invalid event(s). Check the application's DLQ after processing.")


if __name__ == "__main__":
    asyncio.run(main())
