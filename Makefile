.PHONY: install check test integration coverage up benchmark clear-detections
install:
	pip install poetry
	poetry install
check:
	poetry run ruff check src tests
	poetry run ruff format --check src tests
	poetry run mypy
	poetry run lint-imports
test:
	poetry run pytest tests/unit
integration:
	RUN_INTEGRATION=1 poetry run pytest tests/integration
coverage:
	RUN_INTEGRATION=1 poetry run pytest --cov --cov-report=term-missing
up:
	docker compose up --build -d --wait
benchmark:
	poetry run python -m vehicle_detection.tools.benchmark
clear-detections:
	docker compose exec -T postgres psql -U detection -d detection -v ON_ERROR_STOP=1 -c 'TRUNCATE TABLE public.vehicle_detections;'
