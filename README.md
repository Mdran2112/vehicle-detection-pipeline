# Vehicle detection ingestion

Servicio Python para consumir detecciones de cámaras desde NATS JetStream, validar el contrato y persistirlas en PostgreSQL. Implementación asistida con OpenAI Codex para diseño, código, documentación y pruebas.

## Ejecución

Requisitos: Make y Docker con Compose. Para desarrollo local: Python 3.12 y Poetry 2. Ejecutar los comandos desde la raíz del repositorio.

```bash
make up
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

Para borrar todas las detecciones de PostgreSQL con el servicio `postgres` en ejecución:

```bash
make clear-detections
```

Este comando ejecuta `TRUNCATE TABLE public.vehicle_detections`: elimina todas las filas sin reiniciar la secuencia de IDs. No vacía los streams de NATS; los eventos pendientes pueden volver a poblar la tabla mientras la aplicación esté consumiendo.

## Desarrollo y configuración

```bash
make install
docker compose up -d nats postgres
docker compose run --rm migrate
poetry run vehicle-detection
```

`make install` ejecuta `pip install poetry` y luego `poetry install`. Si Poetry 2 ya está instalado, se puede ejecutar directamente `poetry install`.

Comandos disponibles en el Makefile:

| Comando | Acción |
| --- | --- |
| `make install` | Instala Poetry y las dependencias del proyecto. |
| `make up` | Construye y levanta los servicios de Compose en segundo plano, esperando a que estén disponibles. |
| `make test` | Ejecuta las pruebas unitarias de `tests/unit`. |
| `make integration` | Ejecuta las pruebas de `tests/integration` con `RUN_INTEGRATION=1`. |
| `make coverage` | Ejecuta la suite completa con integraciones habilitadas e informa cobertura y líneas sin cubrir. |
| `make benchmark` | Ejecuta el benchmark de ingesta. |
| `make clear-detections` | Elimina todas las filas de `public.vehicle_detections` mediante el contenedor de PostgreSQL. |

Los comandos de integración, cobertura y benchmark requieren NATS y PostgreSQL accesibles y las migraciones aplicadas; no levantan los servicios automáticamente.

`poetry.lock` se incluye en el repositorio y fija las versiones de las dependencias, incluidas las transitivas. Tanto la instalación local como Docker utilizan ese archivo. El build verifica que esté sincronizado con `pyproject.toml` antes de instalar; si se modifican dependencias, ejecutar `poetry lock` y entregar ambos archivos actualizados.

`.env.example` documenta las variables `DETECTION_*`. El servicio lee el entorno del proceso; exportar las variables que se quieran cambiar. Compose suministra sus propias direcciones internas. Credenciales y puertos publicados son únicamente para desarrollo.

Los paquetes y entrypoints de la solución están dentro de `src/`; las herramientas originales del challenge permanecen en `generator/` y `examples/`. Los tests están en `tests/`, las migraciones SQL en `flyway/sql/`. No se crean tablas durante el arranque; Flyway debe haber terminado antes.

## Arquitectura y decisiones

- Dominio inmutable con dataclasses, independiente de Pydantic, SQLAlchemy y NATS.
- DTOs Pydantic estrictos en la interfaz de mensajería. Se acepta cualquier `schema_version` entero positivo si el evento cumple la estructura y validaciones actuales; se rechazan campos adicionales, tanto en la raíz como en los objetos anidados. El número de versión se conserva, pero no selecciona un contrato diferente.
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

La DLQ recibe JSON inválido, campos incorrectos o adicionales y valores de `schema_version` que no sean enteros positivos. No recibe duplicados válidos ni errores de PostgreSQL, que mantienen el tratamiento habitual. Si la publicación del rechazo falla, el consumidor registra el error e intenta NAK con la espera configurada; nunca hace ack del original. Si también falla el NAK, el error termina el servicio y el original queda pendiente.

Cada rechazo contiene `rejection_id`, fecha UTC, subject/stream/secuencia originales, errores de validación y los campos `payload_encoding` y `payload`. Si los bytes originales son UTF-8 válidos, se conservan como string con `payload_encoding: "utf-8"`, incluso si el JSON está malformado. En caso contrario se usa `payload_encoding: "base64"`. Ambas representaciones permiten recuperar los bytes exactos, sin reemplazar caracteres ni normalizar el contenido.

Los nuevos rechazos no incluyen `schema_version`; ese campo sigue perteneciendo al contrato del evento original. Los rechazos existentes no se migran ni eliminan: pueden conservar `schema_version` y, en el formato más antiguo, `payload_base64`. `detection-dlq` muestra los registros tal como están almacenados. Los lectores deben usar `payload_encoding` para interpretar el payload actual y admitir `payload_base64` si necesitan leer registros antiguos.

No se requiere `event_id` válido. `Nats-Msg-Id` se construye con stream y secuencia originales: JetStream deduplica durante 120 segundos. Fuera de esa ventana pueden aparecer duplicados; `rejection_id` permite identificarlos. No se promete exactamente una vez.

Para probar el envío a la DLQ, con las dependencias de `requirements.txt` instaladas:

```bash
make up
curl --fail http://localhost:8080/health/ready
python generator/invalid_event_generator.py
docker compose exec app detection-dlq --limit 20
```

El script publica siete mensajes: JSON malformado, bytes no UTF-8, UUID inválido, ausencia de `camera`, confianza fuera de rango, `schema_version=0` y un campo adicional. Los envía al subject de origen y la aplicación los valida y deriva a la DLQ. Espera confirmación de almacenamiento en JetStream; esa confirmación no implica que el consumidor ya haya terminado de procesarlos. Si todavía no aparecen en la consulta, repetirla después de unos segundos.

Para enviar un solo caso, usar `python generator/invalid_event_generator.py --case invalid-confidence`. También acepta `--nats-url` y `--subject`; `--help` muestra todos los casos disponibles.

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

Para guardar los resultados y recuperar los bytes del primer payload (compatible con registros actuales y antiguos):

```bash
poetry run detection-dlq --limit 20 > /tmp/rechazos.jsonl
python - <<'PY'
import base64
import json
from pathlib import Path

records = Path("/tmp/rechazos.jsonl").read_text(encoding="utf-8").splitlines()
if not records:
    raise SystemExit("La DLQ está vacía.")
record = json.loads(records[0])
if "payload_encoding" in record:
    if record["payload_encoding"] == "utf-8":
        payload = record["payload"].encode("utf-8")
    elif record["payload_encoding"] == "base64":
        payload = base64.b64decode(record["payload"], validate=True)
    else:
        raise SystemExit("Codificación desconocida.")
elif "payload_base64" in record:
    payload = base64.b64decode(record["payload_base64"], validate=True)
else:
    raise SystemExit("Formato de payload desconocido.")
Path("/tmp/evento-rechazado.bin").write_bytes(payload)
PY
```

Configurar nombre, subject y retención con `DETECTION_DLQ_STREAM`, `DETECTION_DLQ_SUBJECT`, `DETECTION_DLQ_MAX_AGE_SECONDS` y `DETECTION_DLQ_MAX_BYTES`. La retención mínima es 120 segundos para cubrir la ventana de deduplicación. Los subjects deben ser literales y distintos. Si el stream existente tiene una configuración incompatible, el arranque falla explicando el campo; no se destruyen datos ni se reconfigura automáticamente.

El escape del texto en JSON, Base64 cuando corresponde y los metadatos aumentan el tamaño del mensaje. Si el rechazo supera el máximo aceptado por NATS, su publicación falla y el original queda pendiente; no se trunca el payload. La retención del stream de origen sigue siendo el límite de recuperación si la DLQ permanece indisponible. Esta versión no incorpora replay automático.

El benchmark utiliza un stream DLQ temporal independiente y lo elimina al finalizar, sin escribir rechazos en la DLQ del servicio.

## Pruebas

```bash
make test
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

_________________________

## Preparación para producción

La aplicación ya cuenta con validación de eventos, idempotencia por `event_id`, transacciones, ACK después del commit, DLQ y endpoints de salud. Para llevarla a producción falta completar la operación ante fallos y validar su capacidad con carga real. Las siguientes mejoras son trabajo pendiente, salvo las capacidades actuales indicadas explícitamente.

1. **Seguridad del despliegue.** Reemplazar las credenciales fijas del Compose por secretos administrados, configurar autenticación y TLS para NATS y conexiones seguras a PostgreSQL, y restringir los puertos de infraestructura a una red privada. Separar el usuario de migraciones del usuario de ingesta con permisos mínimos y ejecutar el contenedor con un usuario sin privilegios.

2. **Recuperación y disponibilidad.** Actualmente hay una sola instancia de PostgreSQL y NATS, con datos en directorios locales. Incorporar backups automáticos, pruebas de restauración y objetivos explícitos de tiempo de recuperación y pérdida de datos tolerable. Evaluar [recuperación a un momento determinado en PostgreSQL (PITR)](https://www.postgresql.org/docs/16/continuous-archiving.html) y dimensionar réplicas y failover según la disponibilidad requerida.

3. **Publicación confirmada desde el origen.** El generador usa Core NATS y no verifica que JetStream haya almacenado cada evento. El productor real debería esperar la confirmación de almacenamiento y reintentar conservando el mismo `event_id`. Los streams también deben estar aprovisionados antes de publicar. La [documentación de NATS](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/streams.md) describe la diferencia entre publicación mediante Core y publicación confirmada mediante JetStream.

4. **Métricas y alertas.** Complementar los logs y health checks con métricas de eventos procesados, duplicados, rechazos, reintentos, latencia y mensajes pendientes. Configurar alertas por falta de progreso, crecimiento de la DLQ y espacio en disco. Responder al health check no garantiza que la ingesta esté al día.

5. **Manejo operativo de errores.** Los reintentos de PostgreSQL esperan cinco segundos y los errores inesperados terminan el proceso. El Compose ya configura `restart: always` para la aplicación; falta detectar y alertar sobre reinicios repetidos, evaluar reintentos con espera progresiva y variación aleatoria, y documentar procedimientos de diagnóstico y recuperación. Incorporar reprocesamiento controlado de la DLQ con trazabilidad, conservando la idempotencia.

6. **Capacidad y retención.** Se procesa un evento por vez, con una transacción por evento y `max_ack_pending=1`. Medir carga sostenida y picos antes de decidir concurrencia, lotes o escalado; agregar instancias que compartan el mismo consumidor durable no elimina ese límite de mensajes pendientes. Dimensionar la retención del stream, actualmente de 24 horas o 1 GiB, según el volumen y la interrupción tolerable: los [límites de JetStream](https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/model_deep_dive.md) pueden eliminar eventos todavía pendientes. Definir también políticas de archivo o eliminación en PostgreSQL y evaluar particionado si el volumen lo requiere.

7. **Pruebas y despliegues automatizados.** Incorporar CI que ejecute pruebas unitarias e integraciones con PostgreSQL y NATS reales en cada cambio. Ampliar las pruebas de fallos con reinicios, cortes de conexión, disco lleno y recuperación de la DLQ. Validar migraciones y compatibilidad entre versiones, y definir cómo volver a una versión anterior. Las pruebas existentes cubren algunos fallos, pero no certifican toda la operación.

8. **Contrato y calidad de datos.** Actualmente, un `event_id` existente con contenido diferente se descarta como duplicado sin detectar la discrepancia. Definir si esa situación requiere una alerta o auditoría. Establecer una estrategia de evolución del esquema y reglas de acceso y conservación para patentes, ubicaciones y payloads de la DLQ.

Para una primera puesta en producción, priorizar seguridad, backups con restauración probada, publicación confirmada, alertas y pruebas de recuperación. Dimensionar concurrencia y alta disponibilidad con el volumen esperado y el tiempo de caída tolerable.
