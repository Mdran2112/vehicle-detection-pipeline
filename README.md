# Vehicle detection ingestion

Python service that consumes camera detections from NATS JetStream, validates the event contract, and persists them in PostgreSQL. OpenAI Codex assisted with design, code, documentation, and tests.

## Running the service

Requirements: Make and Docker with Compose. For local development: Python 3.12 and Poetry 2. Run commands from the repository root.

```bash
make up
curl http://localhost:8080/health/ready
python3 -m venv .venv-tools
. .venv-tools/bin/activate
pip install -r requirements.txt
python generator/event_generator.py --rate 100 --count 1000
docker compose logs -f app
```

Wait for the readiness check to pass before publishing because the service creates the stream at startup. The event generator and example subscriber run on the host. The generator reads camera definitions from `generator/cameras.json`. Its random seed controls synthetic data choices, while UUIDs and timestamps vary between runs.

To inspect live events:

```bash
python examples/print_events.py
```

The example connects to `nats://localhost:4222`. Messages published before it subscribes are not displayed: this example still uses Core NATS.

To inspect stored detections:

```bash
docker compose exec postgres psql -U detection -d detection -c 'SELECT id, event_id, camera_id, detected_at FROM vehicle_detections ORDER BY id DESC LIMIT 10;'
```

`docker compose down` stops the services while preserving data. `docker compose down -v` removes the volumes and all local data.

To delete all detections from PostgreSQL while the `postgres` service is running:

```bash
make clear-detections
```

This command runs `TRUNCATE TABLE public.vehicle_detections`: it removes all rows without resetting the ID sequence. It does not empty the NATS streams; pending events may populate the table again while the application is consuming messages.

## Development and configuration

```bash
make install
docker compose up -d nats postgres
docker compose run --rm migrate
poetry run vehicle-detection
```

`make install` runs `pip install poetry` followed by `poetry install`. If Poetry 2 is already installed, you can run `poetry install` directly.

Available Makefile commands:

| Command | Action |
| --- | --- |
| `make install` | Installs Poetry and the project dependencies. |
| `make up` | Builds and starts the Compose services in the background, waiting until they are ready. |
| `make test` | Runs the unit tests in `tests/unit`. |
| `make integration` | Runs the tests in `tests/integration` with `RUN_INTEGRATION=1`. |
| `make coverage` | Runs the full suite with integration tests enabled and reports coverage and uncovered lines. |
| `make benchmark` | Runs the ingestion benchmark. |
| `make clear-detections` | Deletes all rows from `public.vehicle_detections` through the PostgreSQL container. |

The integration, coverage, and benchmark commands require accessible NATS and PostgreSQL services with migrations applied; they do not start the services automatically.

`poetry.lock` is included in the repository and pins dependency versions, including transitive dependencies. Both local installation and Docker use this file. The build checks that it is synchronized with `pyproject.toml` before installing; if dependencies change, run `poetry lock` and include both updated files.

`.env.example` documents the `DETECTION_*` variables. The service reads the process environment; export any variables you want to change. Compose supplies its own internal addresses. Credentials and exposed ports are intended for development only.

The application's packages and entry points are in `src/`. The event generators are in `generator/`, and `examples/` contains a live subscriber. Tests are in `tests/`, and SQL migrations are in `flyway/sql/`. Run the Flyway migrations before starting the application.

## Architecture and decisions

- Immutable domain models built with dataclasses, independent of Pydantic, SQLAlchemy, and NATS.
- Strict Pydantic DTOs at the messaging interface. Any positive integer `schema_version` is accepted if the event meets the current structure and validation rules; extra fields are rejected at both the root and nested object levels. The version number is preserved but does not select a different contract.
- Ingestion service with a concrete repository and AsyncSession injected through the constructor, without interfaces or a dependency injection container.
- Asynchronous SQLAlchemy repository using Psycopg, a mapper, and a persistence entity.
- The service controls commit/rollback; the consumer acknowledges the message after the service completes.
- PostgreSQL keeps a historical record for each detection, with indexes on camera/date and license plate/date. `id BIGINT GENERATED ALWAYS AS IDENTITY` is the primary key; `event_id UUID UNIQUE NOT NULL` provides idempotency. Gaps in the sequence are normal, including when duplicate inserts are attempted.
- `ON CONFLICT (event_id) DO NOTHING`: the first write wins, without updating historical detections.
- JetStream persists events to disk and delivers them to a durable pull consumer. Processing is sequential, with one transaction per event and at most one unacknowledged message. Memory usage and concurrency are bounded.

The stream retains events for up to 24 hours or 1 GiB. At-least-once delivery applies only to messages that have been stored and are still retained. `generator/event_generator.py` publishes through Core NATS without a storage acknowledgment from the broker. End-to-end exactly-once processing is not guaranteed. A crash after commit but before acknowledgment causes redelivery, which the unique constraint handles.

Invalid messages are logged without printing their payload and published to a persistent DLQ. The original message is acknowledged only after storage of the rejection has been confirmed. PostgreSQL operational errors trigger a rollback, a NAK, and a five-second wait. Unexpected errors terminate the process with a nonzero exit code and leave the message pending. SIGTERM stops new reads and allows thirty seconds for work in progress to finish.

## Observability

- `/health/live`: checks that the process responds.
- `/health/ready`: checks that PostgreSQL is accessible, the NATS connection is active, and the consumer is running.
- Text logs: timestamp, level, logger, message, and available context (result, event_id, and errors).

PostgreSQL is the source for the persisted detection count. The benchmark keeps its own local performance measurements.

## Rejected events (DLQ)

The application creates `VEHICLE_DETECTIONS_DLQ` on `camera.events.vehicle.dlq` before starting the consumer. It retains validation rejections for seven days or up to 100 MiB; the oldest records are removed when those limits are reached. It uses the existing persistent NATS volume. No additional PostgreSQL migrations are required.

The DLQ receives invalid JSON, incorrect or extra fields, and `schema_version` values that are not positive integers. It does not receive valid duplicates or PostgreSQL errors, which retain their usual handling. If publishing a rejection fails, the consumer logs the error and attempts a NAK with the configured delay; it never acknowledges the original message. If the NAK also fails, the error terminates the service and the original message remains pending.

Each rejection contains a `rejection_id`, a UTC timestamp, the original subject/stream/sequence, validation errors, and the `payload_encoding` and `payload` fields. If the original bytes are valid UTF-8, they are preserved as a string with `payload_encoding: "utf-8"`, even if the JSON is malformed. Otherwise, `payload_encoding: "base64"` is used. Both representations allow the exact bytes to be recovered without replacing characters or normalizing the content.

A valid `event_id` is not required. `Nats-Msg-Id` is built from the original stream and sequence: JetStream deduplicates messages for 120 seconds. Duplicates may appear outside that window; `rejection_id` allows them to be identified. Exactly-once processing is not guaranteed.

To test delivery to the DLQ, with the dependencies from `requirements.txt` installed:

```bash
make up
curl --fail http://localhost:8080/health/ready
python generator/invalid_event_generator.py
docker compose exec app detection-dlq --limit 20
```

The script publishes seven messages: malformed JSON, non-UTF-8 bytes, an invalid UUID, a missing `camera`, an out-of-range confidence value, `schema_version=0`, and an extra field. It sends them to the source subject, and the application validates and routes them to the DLQ. It waits for JetStream to confirm storage; that confirmation does not mean the consumer has finished processing them. If they do not appear in the query yet, try again after a few seconds.

To send a single case, use `python generator/invalid_event_generator.py --case invalid-confidence`. The script also accepts `--nats-url` and `--subject`; `--help` lists all available cases.

After updating the code, register the command:

```bash
poetry install --only-root
poetry run detection-dlq --limit 20
```

You can also run it inside the updated container:

```bash
docker compose exec app detection-dlq --limit 20
```

The query displays the most recent rejections first, with one JSON record per line. It reads the stream directly: it does not create consumers, acknowledge messages, or delete data. An empty DLQ produces no output; a missing DLQ produces an error. `--limit` must be positive.

Configure the name, subject, and retention using `DETECTION_DLQ_STREAM`, `DETECTION_DLQ_SUBJECT`, `DETECTION_DLQ_MAX_AGE_SECONDS`, and `DETECTION_DLQ_MAX_BYTES`. The minimum retention is 120 seconds to cover the deduplication window. Subjects must be literal and distinct. If the existing stream has an incompatible configuration, startup fails with an explanation of the field; no data is destroyed and no automatic reconfiguration takes place.

JSON escaping, Base64 encoding when needed, and metadata increase the message size. If a rejection exceeds the maximum size accepted by NATS, publishing fails and the original message remains pending; the payload is not truncated. The source stream's retention remains the recovery limit if the DLQ stays unavailable. This version does not include automatic replay.

The benchmark uses a separate temporary DLQ stream and deletes it when finished, without writing rejections to the service's DLQ.

## Tests

```bash
make test
docker compose up -d nats postgres
docker compose run --rm migrate
make integration
make coverage
```

Tests focus on service behavior:

- Unit tests: accepting valid events, rejecting invalid data, committing or rolling back transactions, acknowledging processed messages, and retrying after failures. They also verify that the DLQ preserves the original content and that queries return the most recent rejections.
- Integration tests: storing a single detection when duplicates arrive concurrently, processing a redelivery after commit without acknowledgment, and querying rejections without duplicating or deleting them. These use real PostgreSQL and NATS services.

`RUN_INTEGRATION=1` enables integration tests; they require accessible services with migrations applied. Use a dedicated test database: the tests insert and delete only records with their own UUIDs.

`make coverage` reports service coverage, excluding tools and without enforcing a minimum percentage. Integration tests must also run for a complete measurement.

## Performance

With the services running and dependencies installed:

```bash
make benchmark
```

Run from the repository root. The benchmark reuses the external generator without packaging it; for a different location, use `poetry run python -m vehicle_detection.tools.benchmark --generator-dir /path/to/generator`.

It publishes 1,000 events per scenario at target rates of 10, 100, and 500 events/s, using an isolated subject and stream. It uses JetStream publish acknowledgments and reports the actual rate, persisted rows, total time, and drain time. It waits up to 120 seconds after publishing. It removes its own rows and stream when finished. It shares the database: run without competing workloads to compare results.

Text logs go to stderr: connection, stream creation, the start and end of each scenario, progress every five seconds, waiting for persistence, errors, and cleanup. JSON results remain on stdout.

Record hardware, versions, competing workloads, and JSON output when reporting results. No fabricated figures are included, and no throughput is guaranteed before measurement.

_________________________

## Production readiness

The application already provides event validation, idempotency through `event_id`, transactions, ACK after commit, a DLQ, and health endpoints. Moving to production requires further work on operating through failures and validating capacity under real load. The following improvements are pending, except for the existing capabilities explicitly mentioned.

1. **Deployment security.** Replace the fixed Compose credentials with managed secrets, configure authentication and TLS for NATS and secure PostgreSQL connections, and restrict infrastructure ports to a private network. Separate the migration user from the ingestion user with least-privilege permissions, and run the container as an unprivileged user.

2. **Recovery and availability.** There is currently a single instance each of PostgreSQL and NATS, with data in local directories. Add automated backups, restore tests, and explicit recovery time and acceptable data loss objectives. Evaluate [PostgreSQL point-in-time recovery (PITR)](https://www.postgresql.org/docs/16/continuous-archiving.html) and plan replicas and failover according to availability requirements.

3. **Confirmed publishing at the source.** The generator uses Core NATS and does not verify that JetStream has stored each event. The production publisher should wait for storage confirmation and retry using the same `event_id`. Streams must also be provisioned before publishing. The [NATS documentation](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/streams.md) explains the difference between Core publishing and confirmed JetStream publishing.

4. **Metrics and alerts.** Supplement logs and health checks with metrics for processed events, duplicates, rejections, retries, latency, and pending messages. Configure alerts for lack of progress, DLQ growth, and disk space. A successful health check does not guarantee that ingestion is up to date.

5. **Operational error handling.** PostgreSQL retries wait five seconds, and unexpected errors terminate the process. Compose already sets `restart: always` for the application; remaining work includes detecting and alerting on repeated restarts, evaluating retries with exponential backoff and jitter, and documenting diagnostic and recovery procedures. Add controlled DLQ reprocessing with traceability while preserving idempotency.

6. **Capacity and retention.** Events are processed one at a time, with one transaction per event and `max_ack_pending=1`. Measure sustained and peak loads before choosing concurrency, batching, or scaling; adding instances that share the same durable consumer does not remove this limit on unacknowledged messages. Size stream retention, currently 24 hours or 1 GiB, according to volume and acceptable outage duration: [JetStream limits](https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/model_deep_dive.md) can remove events that are still pending. Also define archiving or deletion policies in PostgreSQL and evaluate partitioning if the volume requires it.

7. **Automated testing and deployments.** Add CI that runs unit and integration tests with real PostgreSQL and NATS services on every change. Expand failure testing to cover restarts, connection loss, full disks, and DLQ recovery. Validate migrations and compatibility between versions, and define how to roll back to an earlier version. The existing tests cover some failures but do not certify the entire operation.

8. **Contract and data quality.** An existing `event_id` with different content is currently discarded as a duplicate without detecting the discrepancy. Decide whether this situation requires an alert or an audit. Establish a schema evolution strategy and access and retention rules for license plates, locations, and DLQ payloads.
