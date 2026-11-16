import asyncio
import logging

from vehicle_detection.bootstrap.runtime import run

if __name__ == "__main__":
    try:
        asyncio.run(run())
    except Exception:
        logging.getLogger(__name__).exception("service_failed")
        raise SystemExit(1) from None
