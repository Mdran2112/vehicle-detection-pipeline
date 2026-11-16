# Data Engineer Technical Challenge — Event Generator

This repository contains the minimal infrastructure used for the technical exercise:

* a NATS server;
* a Python generator that simulates vehicle detections produced by distributed cameras;
* a minimal Python consumer example that prints received events to the console;
* documentation for the event contract.

## Requirements

* Docker + Docker Compose
* Python 3.10+

## 1. Start NATS

```bash
docker compose up -d
```

NATS will be available at:

* client connection: `nats://localhost:4222`
* monitoring endpoint: `http://localhost:8222`

Check the container status with:

```bash
docker compose ps
```

## 2. Create a Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 3. Run the event generator

Publish 10 events per second until interrupted:

```bash
python generator/event_generator.py
```

Publish 100 events per second and stop after 10,000 events:

```bash
python generator/event_generator.py --rate 100 --count 10000
```

Use a fixed random seed to reproduce the generator's synthetic random choices:

```bash
python generator/event_generator.py --rate 20 --seed 1234
```

UUIDs and timestamps are generated independently and therefore differ between runs.

Run `--help` to see all supported options:

```bash
python generator/event_generator.py --help
```

## 4. Verify event consumption

The repository includes a minimal consumer example that can be used to verify that NATS and the event generator are working correctly.

In one terminal, run:

```bash
python examples/print_events.py
```

The script will connect to NATS and wait for events published to the default subject:

```text
camera.events.vehicle
```

In another terminal, start the event generator:

```bash
python generator/event_generator.py --rate 10
```

The consumer should begin printing the received events to the console.

For example:

```json
{
  "event_id": "12ab604a-36ca-4c6f-90d9-4e2ee6137a20",
  "schema_version": 1,
  "detected_at": "2026-08-17T21:14:53.281Z",
  "camera": {
    "camera_id": "CAM_003",
    "latitude": -34.6469,
    "longitude": -58.6302,
    "direction": "W"
  },
  "plate": {
    "text": "AB123CD",
    "confidence": 0.9471
  },
  "vehicle": {
    "type": "car",
    "brand": "Toyota",
    "model": "Corolla",
    "color": "white",
    "attributes_confidence": 0.8914
  }
}
```

> **Important:** `examples/print_events.py` is provided only as a minimal example of how to connect to NATS and receive events. It is not intended to represent a recommended architecture or a starting implementation for the technical challenge.
>
> The design of the consumer service, event validation, persistence strategy, error handling, concurrency model, observability and other architectural decisions are intentionally left to the candidate.

## NATS subject

By default, events are published to:

```text
camera.events.vehicle
```

The subject can be changed using `--subject`.

## Event contract

See [`docs/event-format.md`](docs/event-format.md) for the complete event format and field definitions.

## Project structure

```text
.
├── .gitignore
├── CHALLENGE.md
├── README.md
├── docker-compose.yml
├── requirements.txt
├── generator/
│   ├── event_generator.py
│   └── cameras.json
├── examples/
│   └── print_events.py
└── docs/
    └── event-format.md
```

## Stopping the environment

```bash
docker compose down
```
