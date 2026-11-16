FROM python:3.12.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
RUN pip install poetry==2.2.1 && poetry config virtualenvs.create false
COPY pyproject.toml ./
RUN poetry install --only main --no-root

COPY src ./src

CMD ["python", "-m", "vehicle_detection"]
