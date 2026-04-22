FROM bitnamilegacy/spark:3.5.1

USER root

# Download JDBC drivers for MSSQL and Postgres so Spark can read/write both
ARG MSSQL_JDBC_VERSION=12.6.3
ARG POSTGRES_JDBC_VERSION=42.7.3

RUN mkdir -p /opt/bitnami/spark/jars \
 && python -c "import urllib.request as u; u.urlretrieve('https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/${MSSQL_JDBC_VERSION}.jre11/mssql-jdbc-${MSSQL_JDBC_VERSION}.jre11.jar', '/opt/bitnami/spark/jars/mssql-jdbc.jar')" \
 && python -c "import urllib.request as u; u.urlretrieve('https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar', '/opt/bitnami/spark/jars/postgresql.jar')"

USER 1001
