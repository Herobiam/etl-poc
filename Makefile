.PHONY: help up down logs ps seed trigger-dag test test-unit test-dag test-integration lint fmt precommit clean \
	openshift-up openshift-down openshift-status openshift-images openshift-trigger-dag

COMPOSE ?= docker compose
OC      ?= oc
OC_NS   ?= goaml-etl
OC_TAG  ?= v1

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
	@echo ""
	@echo "OpenShift (CRC) targets:"
	@echo "  openshift-images       Build + push airflow/spark/mock-api to CRC's internal registry"
	@echo "  openshift-up           Apply the Kustomize base to the current oc context"
	@echo "  openshift-status       Show pods, jobs, and routes in the goaml-etl namespace"
	@echo "  openshift-trigger-dag  Trigger goaml_poc_etl_dag inside the airflow-scheduler pod"
	@echo "  openshift-down         Delete everything applied by openshift-up (destructive)"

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

openshift-images:
	@REG=$$($(OC) registry info) ; \
	echo "Pushing to $$REG/$(OC_NS)/*:$(OC_TAG)" ; \
	docker build -t $$REG/$(OC_NS)/airflow:$(OC_TAG)  -f docker/airflow/Dockerfile  . && \
	docker build -t $$REG/$(OC_NS)/spark:$(OC_TAG)    -f docker/spark/Dockerfile    . && \
	docker build -t $$REG/$(OC_NS)/mock-api:$(OC_TAG) -f docker/mock-api/Dockerfile . && \
	docker push $$REG/$(OC_NS)/airflow:$(OC_TAG) && \
	docker push $$REG/$(OC_NS)/spark:$(OC_TAG) && \
	docker push $$REG/$(OC_NS)/mock-api:$(OC_TAG)

openshift-up:
	$(OC) apply -k deploy/openshift/

openshift-status:
	$(OC) get pods,jobs,routes -n $(OC_NS)

openshift-trigger-dag:
	$(OC) -n $(OC_NS) exec deploy/airflow-scheduler -- \
		airflow dags trigger goaml_poc_etl_dag

openshift-down:
	$(OC) delete -k deploy/openshift/
