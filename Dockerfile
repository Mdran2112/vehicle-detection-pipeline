FROM python:3.12.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
RUN pip install poetry==2.2.1 && poetry config virtualenvs.create false
COPY pyproject.toml poetry.lock ./
RUN poetry check --lock && poetry install --only main --no-root --no-interaction

COPY src ./src
RUN poetry install --only-root
RUN python -c "from vehicle_detection.__main__ import main"

CMD ["vehicle-detection"]
