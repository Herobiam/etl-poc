.PHONY: help up down logs ps seed trigger-dag test test-unit test-dag test-integration lint fmt precommit clean

COMPOSE ?= docker compose

help:
	@echo "Targets:"
	@echo "  up                 Start the full stack (Airflow + Spark + MSSQL + Postgres + mock API)"
	@echo "  down               Stop and remove containers"
	@echo "  logs               Tail logs from all services"
	@echo "  seed               Re-run MSSQL seed SQL"
	@echo "  trigger-dag        Trigger goaml_poc_etl_dag for today"
	@echo "  test               Run unit + dag tests"
	@echo "  test-unit          Run unit tests only"
	@echo "  test-dag           Run DAG integrity tests (requires airflow locally)"
	@echo "  test-integration   Run end-to-end tests against running stack"
	@echo "  lint               Run ruff + black --check"
	@echo "  fmt                Auto-format with black + ruff --fix"
	@echo "  precommit          Run all pre-commit hooks"
	@echo "  clean              Remove docker volumes (destructive)"

up:
	$(COMPOSE) --env-file .env up -d --build
	@echo "Airflow UI  -> http://localhost:8080 (admin/admin)"
	@echo "Spark UI    -> http://localhost:8081"
	@echo "Mock API    -> http://localhost:8000/health"

down:
	$(COMPOSE) --env-file .env down

logs:
	$(COMPOSE) --env-file .env logs -f --tail=200

ps:
	$(COMPOSE) --env-file .env ps

seed:
	$(COMPOSE) --env-file .env run --rm mssql-seed

trigger-dag:
	$(COMPOSE) --env-file .env exec airflow-scheduler \
		airflow dags trigger goaml_poc_etl_dag

test: test-unit test-dag

test-unit:
	pytest tests/unit --cov=etl --cov-report=term-missing

test-dag:
	pytest tests/dag

test-integration:
	pytest -m integration tests/integration

lint:
	ruff check .
	black --check .

fmt:
	ruff check . --fix
	black .

precommit:
	pre-commit run --all-files

clean:
	$(COMPOSE) --env-file .env down -v
