FROM bitnamilegacy/spark:3.5.1

USER root

# Download JDBC drivers for MSSQL and Postgres so Spark can read/write both
ARG MSSQL_JDBC_VERSION=12.6.3
ARG POSTGRES_JDBC_VERSION=42.7.3

RUN mkdir -p /opt/bitnami/spark/jars \
 && python -c "import urllib.request as u; u.urlretrieve('https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/${MSSQL_JDBC_VERSION}.jre11/mssql-jdbc-${MSSQL_JDBC_VERSION}.jre11.jar', '/opt/bitnami/spark/jars/mssql-jdbc.jar')" \
 && python -c "import urllib.request as u; u.urlretrieve('https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar', '/opt/bitnami/spark/jars/postgresql.jar')"

# Bake Spark job code + shared ETL helpers + config into the image.
# docker-compose still bind-mounts these paths at runtime, which cleanly
# shadows the baked copies during local development.
COPY --chown=1001:0 spark_jobs/ /opt/spark_jobs/
COPY --chown=1001:0 etl/        /opt/etl/
COPY --chown=1001:0 config/     /opt/config/

USER 1001
