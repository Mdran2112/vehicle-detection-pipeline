"""Read recent DLQ records without creating a consumer or deleting messages."""

import argparse
import asyncio
import sys

import nats
from nats.js.client import JetStreamContext
from nats.js.errors import NotFoundError

from vehicle_detection.bootstrap.configuration.settings import Settings


async def read_recent(js: JetStreamContext, stream: str, limit: int) -> list[bytes]:
    info = await js.stream_info(stream)
    records: list[bytes] = []
    if info.state.last_seq == 0:
        return records
    for sequence in range(info.state.last_seq, info.state.first_seq - 1, -1):
        if len(records) >= limit:
            break
        try:
            message = await js.get_msg(stream, seq=sequence)
        except NotFoundError:
            continue  # Retention or deletion can leave gaps in stream sequences.
        if message.data is not None:
            records.append(message.data)
    return records


async def run(limit: int) -> None:
    settings = Settings()
    nc = await nats.connect(
        settings.nats_url,
        max_reconnect_attempts=1,
        reconnect_time_wait=0.1,
        connect_timeout=2,
    )
    try:
        for record in await read_recent(nc.jetstream(), settings.dlq_stream, limit):
            print(record.decode("utf-8"))
    finally:
        await nc.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    if args.limit <= 0:
        parser.error("--limit must be positive")
    try:
        asyncio.run(run(args.limit))
    except Exception as error:
        print(f"DLQ query failed: {error}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
