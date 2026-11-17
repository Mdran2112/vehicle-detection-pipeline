# Vehicle detection ingestion

Servicio Python para consumir detecciones de cámaras desde NATS JetStream, validar el contrato y persistirlas en PostgreSQL. Implementación asistida con OpenAI Codex para diseño, código, documentación y pruebas.

## Ejecución

Requisitos: Docker con Compose. Para desarrollo local: Python 3.12 y Poetry 2.

```bash
docker compose up --build -d --wait
curl http://localhost:8080/health/ready
python3 -m venv .venv-tools
. .venv-tools/bin/activate
pip install -r requirements.txt
python generator/event_generator.py --rate 100 --count 1000
docker compose logs -f app
```

Esperar readiness antes de publicar: el servicio crea el stream al arrancar. Las herramientas originales se ejecutan desde el host, por fuera del servicio: `generator/event_generator.py`, `generator/cameras.json` y `examples/print_events.py`. La semilla no reproduce UUIDs ni timestamps.

Para inspeccionar eventos en vivo:

```bash
python examples/print_events.py
```

El ejemplo se conecta a `nats://localhost:4222`. Los mensajes anteriores a su suscripción no se muestran: este ejemplo sigue usando NATS Core.

Consultar persistencia:

```bash
docker compose exec postgres psql -U detection -d detection -c 'SELECT id, event_id, camera_id, detected_at FROM vehicle_detections ORDER BY id DESC LIMIT 10;'
```

`docker compose down` detiene los servicios conservando datos. `docker compose down -v` borra los volúmenes y todos los datos locales.

## Desarrollo y configuración

```bash
poetry install
docker compose up -d nats postgres
docker compose run --rm migrate
poetry run vehicle-detection
```

`poetry.lock` se incluye en el repositorio y fija las versiones de las dependencias, incluidas las transitivas. Tanto la instalación local como Docker utilizan ese archivo. El build verifica que esté sincronizado con `pyproject.toml` antes de instalar; si se modifican dependencias, ejecutar `poetry lock` y entregar ambos archivos actualizados.

`.env.example` documenta las variables `DETECTION_*`. El servicio lee el entorno del proceso; exportar las variables que se quieran cambiar. Compose suministra sus propias direcciones internas. Credenciales y puertos publicados son únicamente para desarrollo.

Los paquetes y entrypoints de la solución están dentro de `src/`; las herramientas originales del challenge permanecen en `generator/` y `examples/`. Los tests están en `tests/`, las migraciones SQL en `flyway/sql/`. No se crean tablas durante el arranque; Flyway debe haber terminado antes.

## Arquitectura y decisiones

- Dominio inmutable con dataclasses, independiente de Pydantic, SQLAlchemy y NATS.
- DTOs Pydantic estrictos en la interfaz de mensajería. Campos adicionales compatibles se ignoran; versiones desconocidas se rechazan.
- Servicio de ingesta con repositorio concreto y AsyncSession inyectados por constructor, sin interfaces ni contenedor DI.
- Repositorio SQLAlchemy asíncrono con Psycopg, mapper y entidad de persistencia.
- El servicio controla commit/rollback; el consumidor confirma después de finalizarlo.
- PostgreSQL conserva un registro histórico por detección, con índices por cámara/fecha y patente/fecha. `id BIGINT GENERATED ALWAYS AS IDENTITY` es PK; `event_id UUID UNIQUE NOT NULL` proporciona idempotencia. Los huecos en la secuencia son normales, incluso al intentar insertar duplicados.
- `ON CONFLICT (event_id) DO NOTHING`: primera escritura prevalece, sin actualizar detecciones históricas.
- JetStream persiste eventos en disco y entrega a un consumidor durable pull. Procesamiento secuencial, una transacción por evento y máximo un mensaje pendiente. Memoria y concurrencia acotadas.

El stream retiene hasta 24 horas o 1 GiB. La entrega al menos una vez se limita a mensajes almacenados y todavía retenidos. El generador original publica mediante Core NATS: no recibe confirmación de persistencia del broker. No se promete exactamente una vez de extremo a extremo. Un crash después del commit y antes del ack provoca reentrega, resuelta por la restricción única.

Los mensajes inválidos se registran sin imprimir el payload y se publican en una DLQ persistente. El original se confirma únicamente después de recibir la confirmación de almacenamiento del rechazo. Los errores operacionales de PostgreSQL generan rollback, NAK y espera de cinco segundos. Los errores inesperados terminan el proceso con código distinto de cero y dejan el mensaje pendiente. SIGTERM detiene nuevas lecturas y concede treinta segundos al trabajo en curso.

## Observabilidad

- `/health/live`: respuesta del proceso.
- `/health/ready`: PostgreSQL accesible, conexión NATS activa y consumidor vivo.
- Logs en texto: timestamp, nivel, logger, mensaje y contexto disponible (resultado, event_id y errores).

PostgreSQL es la fuente para el conteo persistido. El benchmark conserva sus mediciones locales de rendimiento.

## Eventos rechazados (DLQ)

La aplicación crea `VEHICLE_DETECTIONS_DLQ` sobre `camera.events.vehicle.dlq` antes de iniciar el consumidor. Conserva los rechazos de validación durante siete días o hasta 100 MiB; al alcanzar esos límites se eliminan los más antiguos. Se utiliza el volumen persistente de NATS existente. PostgreSQL no requiere migraciones adicionales.

La DLQ recibe JSON inválido, campos incorrectos y versiones no soportadas. No recibe duplicados válidos ni errores de PostgreSQL, que mantienen el tratamiento habitual. Si la publicación del rechazo falla, el consumidor registra el error e intenta NAK con la espera configurada; nunca hace ack del original. Si también falla el NAK, el error termina el servicio y el original queda pendiente.

Cada rechazo contiene versión de formato, `rejection_id`, fecha UTC, subject/stream/secuencia originales, errores de validación y `payload_base64` con los bytes exactos del mensaje, incluso si no es UTF-8. No requiere `event_id` válido. `Nats-Msg-Id` se construye con stream y secuencia originales: JetStream deduplica durante 120 segundos. Fuera de esa ventana pueden aparecer duplicados; `rejection_id` permite identificarlos. No se promete exactamente una vez.

Después de actualizar el código, registrar el comando:

```bash
poetry install --only-root
poetry run detection-dlq --limit 20
```

También se puede ejecutar dentro del contenedor actualizado:

```bash
docker compose exec app detection-dlq --limit 20
```

La consulta muestra primero los rechazos más recientes, un JSON por línea. Lee directamente el stream: no crea consumidores, no confirma mensajes ni elimina datos. Una DLQ vacía no produce líneas; si no existe, se informa un error. `--limit` debe ser positivo.

Para guardar los resultados y recuperar los bytes del primer payload:

```bash
poetry run detection-dlq --limit 20 > /tmp/rechazos.jsonl
python -c 'import base64,json,pathlib; r=json.loads(pathlib.Path("/tmp/rechazos.jsonl").read_text().splitlines()[0]); pathlib.Path("/tmp/evento-rechazado.bin").write_bytes(base64.b64decode(r["payload_base64"]))'
```

Configurar nombre, subject y retención con `DETECTION_DLQ_STREAM`, `DETECTION_DLQ_SUBJECT`, `DETECTION_DLQ_MAX_AGE_SECONDS` y `DETECTION_DLQ_MAX_BYTES`. La retención mínima es 120 segundos para cubrir la ventana de deduplicación. Los subjects deben ser literales y distintos. Si el stream existente tiene una configuración incompatible, el arranque falla explicando el campo; no se destruyen datos ni se reconfigura automáticamente.

Base64 y los metadatos aumentan el tamaño del mensaje. Si el rechazo supera el máximo aceptado por NATS, su publicación falla y el original queda pendiente; no se trunca el payload. La retención del stream de origen sigue siendo el límite de recuperación si la DLQ permanece indisponible. Esta versión no incorpora replay automático.

El benchmark utiliza un stream DLQ temporal independiente y lo elimina al finalizar, sin escribir rechazos en la DLQ del servicio.

## Pruebas

```bash
make test
make check
docker compose up -d nats postgres
docker compose run --rm migrate
make integration
make coverage
```

Tests pytest dentro de clases `Test*`. Unitarias: validación, mapeo, transacciones y decisiones de ack/reintento. Integración: PostgreSQL real, IDs generados, unicidad concurrente, rollback y NATS real con reconexión después de commit sin ack. `RUN_INTEGRATION=1` habilita las integraciones; requieren servicios migrados y accesibles. Usar una base dedicada a pruebas: las pruebas insertan y eliminan únicamente sus UUIDs.

Ruff valida estilo, mypy usa modo estricto e import-linter protege las dependencias del dominio y aplicación. La cobertura configurada exige 85 % del servicio, excluyendo herramientas. El objetivo no debe considerarse alcanzado hasta ejecutar la suite completa.

## Rendimiento

Con servicios levantados y dependencias instaladas:

```bash
make benchmark
```

Ejecutar desde la raíz del repositorio. El benchmark reutiliza el generador externo sin empaquetarlo; para otra ubicación usar `poetry run python -m vehicle_detection.tools.benchmark --generator-dir /ruta/al/generator`.

Publica 1.000 eventos por escenario a frecuencias objetivo de 10, 100 y 500 eventos/s, sobre subject y stream aislados. Usa confirmaciones de publicación JetStream; informa tasa real, filas persistidas, tiempo total y tiempo de drenaje. Espera hasta 120 segundos después de publicar. Limpia sus propias filas y stream al finalizar. Comparte la base de datos: ejecutar sin otra carga para comparar resultados.

Los logs de texto se escriben en stderr: conexión, creación del stream, inicio y fin de cada escenario, progreso cada cinco segundos, espera de persistencia, errores y limpieza. Los resultados JSON permanecen en stdout.

Registrar hardware, versiones, carga competidora y salida JSON al reportar resultados. No se incluyen cifras inventadas ni se garantiza una tasa antes de medirla.

## Estado de validación y limitaciones

Verificación tras incorporar la DLQ: 62 tests aprobados y 93,97 % de cobertura del servicio; cuatro integraciones quedan deshabilitadas por defecto. La ejecución separada de la nueva integración contra NATS no terminó dentro del límite de tiempo del entorno, por lo que no se considera validada aquí. El paquete generado incluye el comando `detection-dlq` y el lint/formato de los archivos de la DLQ pasa.

Persisten controles anteriores ajenos a la DLQ: mypy señala el acceso a `nats.NATS` en runtime e import-linter detecta dependencias de infraestructura/interfaz en los mappers ubicados en domain. Los resultados de rendimiento deben obtenerse en el entorno de evaluación.

La solución privilegia claridad para el challenge. Evolución posible: reprocesamiento de la DLQ, publicación confirmada en el generador, pruebas de fallos con proxy de red, batches, concurrencia medida, alta disponibilidad y políticas de retención acordes al volumen. No incluye API de negocio, interfaz gráfica ni dashboards.
