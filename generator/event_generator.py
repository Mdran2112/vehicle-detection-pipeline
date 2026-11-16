#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import json
import random
import signal
import string
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import nats

DEFAULT_SUBJECT = "camera.events.vehicle"
DEFAULT_NATS_URL = "nats://localhost:4222"

VEHICLE_TYPES = ["car", "pickup", "suv", "truck", "bus", "motorcycle"]
BRANDS_MODELS = {
    "Toyota": ["Corolla", "Hilux", "Etios", "Yaris"],
    "Volkswagen": ["Gol", "Amarok", "Taos", "Polo"],
    "Ford": ["Ranger", "Focus", "Ka", "Territory"],
    "Chevrolet": ["Onix", "Cruze", "Tracker", "S10"],
    "Renault": ["Sandero", "Logan", "Duster", "Kangoo"],
    "Fiat": ["Cronos", "Argo", "Toro", "Strada"],
    "Peugeot": ["208", "2008", "Partner", "3008"],
}
COLORS = ["white", "black", "gray", "silver", "blue", "red", "green", "brown"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate synthetic vehicle detection events and publish them to NATS."
    )
    parser.add_argument("--nats-url", default=DEFAULT_NATS_URL)
    parser.add_argument("--subject", default=DEFAULT_SUBJECT)
    parser.add_argument(
        "--rate", type=float, default=10.0, help="Target events per second. Must be > 0."
    )
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Number of events to publish. 0 means run until interrupted.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed for reproducible synthetic data choices.",
    )
    parser.add_argument("--cameras", type=Path, default=Path(__file__).with_name("cameras.json"))
    return parser.parse_args()


def random_plate(rng: random.Random) -> str:
    # Synthetic Mercosur-like format. Values are random and not tied to real vehicles.
    letters = "".join(rng.choices(string.ascii_uppercase, k=2))
    digits = "".join(rng.choices(string.digits, k=3))
    suffix = "".join(rng.choices(string.ascii_uppercase, k=2))
    return f"{letters}{digits}{suffix}"


def build_vehicle_pool(rng: random.Random, size: int = 250) -> list[dict[str, Any]]:
    pool: list[dict[str, Any]] = []
    seen_plates: set[str] = set()

    while len(pool) < size:
        plate = random_plate(rng)
        if plate in seen_plates:
            continue
        seen_plates.add(plate)
        brand = rng.choice(list(BRANDS_MODELS))
        pool.append(
            {
                "plate": plate,
                "brand": brand,
                "model": rng.choice(BRANDS_MODELS[brand]),
                "color": rng.choice(COLORS),
                "vehicle_type": rng.choice(VEHICLE_TYPES),
            }
        )
    return pool


def generate_event(
    rng: random.Random, cameras: list[dict[str, Any]], vehicles: list[dict[str, Any]]
) -> dict[str, Any]:
    camera = rng.choice(cameras)
    vehicle = rng.choice(vehicles)
    now = datetime.now(timezone.utc)

    return {
        "event_id": str(uuid.uuid4()),
        "schema_version": 1,
        "detected_at": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "camera": {
            "camera_id": camera["camera_id"],
            "latitude": camera["latitude"],
            "longitude": camera["longitude"],
            "direction": camera["direction"],
        },
        "plate": {
            "text": vehicle["plate"],
            "confidence": round(rng.uniform(0.75, 0.999), 4),
        },
        "vehicle": {
            "type": vehicle["vehicle_type"],
            "brand": vehicle["brand"],
            "model": vehicle["model"],
            "color": vehicle["color"],
            "attributes_confidence": round(rng.uniform(0.65, 0.995), 4),
        },
    }


async def main() -> None:
    args = parse_args()
    if args.rate <= 0:
        raise SystemExit("--rate must be > 0")
    if args.count < 0:
        raise SystemExit("--count must be >= 0")

    rng = random.Random(args.seed)
    cameras = json.loads(args.cameras.read_text(encoding="utf-8"))
    vehicles = build_vehicle_pool(rng)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    connected = False

    async def error_callback(error: Exception) -> None:
        if connected:
            print(f"NATS error: {error}", file=sys.stderr)

    print(f"Connecting to {args.nats_url} ...")
    try:
        nc = await asyncio.wait_for(
            nats.connect(
                args.nats_url,
                connect_timeout=5,
                max_reconnect_attempts=-1,
                error_cb=error_callback,
            ),
            timeout=5,
        )
    except (asyncio.TimeoutError, nats.errors.NoServersError):
        raise SystemExit(
            f"Failed to connect to NATS at {args.nats_url}: server unavailable"
        ) from None
    connected = True
    print(f"Publishing to subject '{args.subject}' at ~{args.rate:g} events/s")

    period = 1.0 / args.rate
    published = 0
    started = time.monotonic()
    next_publish = started

    try:
        while not stop.is_set() and (args.count == 0 or published < args.count):
            event = generate_event(rng, cameras, vehicles)
            payload = json.dumps(event, separators=(",", ":")).encode("utf-8")
            await nc.publish(args.subject, payload)
            published += 1

            if published % max(1, int(args.rate * 5)) == 0:
                elapsed = max(time.monotonic() - started, 1e-9)
                print(f"published={published} avg_rate={published / elapsed:.1f} events/s")

            next_publish += period
            delay = next_publish - time.monotonic()
            if delay > 0:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
            else:
                # If the producer falls behind, reset the schedule instead of creating a burst.
                next_publish = time.monotonic()

        await nc.flush(timeout=5)
    finally:
        await nc.drain()

    elapsed = max(time.monotonic() - started, 1e-9)
    print(
        f"Finished. Published {published} events in {elapsed:.2f}s ({published / elapsed:.1f} events/s average)."
    )


if __name__ == "__main__":
    asyncio.run(main())
