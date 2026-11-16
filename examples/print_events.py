import asyncio

from nats.aio.client import Client as NATS


async def main():
    nc = NATS()

    await nc.connect("nats://localhost:4222")

    async def message_handler(msg):
        print(msg.data.decode())

    await nc.subscribe("camera.events.vehicle", cb=message_handler)

    print("Listening for events...")

    try:
        while True:
            await asyncio.sleep(1)
    finally:
        await nc.drain()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
