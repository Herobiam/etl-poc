FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        default-jre-headless \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow

COPY requirements/airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

# Bake application code into the image so OpenShift pods don't need code-mount
# PVCs. docker-compose still bind-mounts these paths at runtime, which cleanly
# shadows the baked copies during local development.
COPY --chown=airflow:root dags/          /opt/airflow/dags/
COPY --chown=airflow:root plugins/       /opt/airflow/plugins/
COPY --chown=airflow:root etl/           /opt/airflow/etl/
COPY --chown=airflow:root spark_jobs/    /opt/airflow/spark_jobs/
COPY --chown=airflow:root config/        /opt/airflow/config/
COPY --chown=airflow:root great_expectations/ /opt/airflow/great_expectations/
