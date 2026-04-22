"""Custom Airflow sensor that checks every source is ready.

A "source" is ready when:
  * the database connection can be opened and a trivial ``SELECT 1`` runs,
  * every declared CSV file exists and is non-empty,
  * every HTTP endpoint returns 2xx on a health probe.

The sensor aggregates results so a single poke reports *all* problems at
once, instead of flapping one source at a time.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

import requests
from airflow.sensors.base import BaseSensorOperator


class DataSourceSensor(BaseSensorOperator):
    """Poke-mode sensor that verifies connectivity to every declared source."""

    template_fields = ("csv_paths",)

    def __init__(
        self,
        *,
        mssql_conn_id: str | None = None,
        postgres_conn_id: str | None = None,
        csv_paths: Iterable[str] = (),
        http_health_urls: Iterable[str] = (),
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.mssql_conn_id = mssql_conn_id
        self.postgres_conn_id = postgres_conn_id
        self.csv_paths = list(csv_paths)
        self.http_health_urls = list(http_health_urls)

    # ---- individual probes (overridable for tests) -----------------

    def _probe_sql(self, hook, label: str) -> str | None:
        try:
            hook.get_first("SELECT 1")
            return None
        except Exception as exc:  # pragma: no cover - surfaced via sensor retries
            return f"{label}: {exc.__class__.__name__}: {exc}"

    def _probe_csv(self, path: str) -> str | None:
        p = Path(path)
        if not p.exists():
            return f"csv missing: {path}"
        if p.stat().st_size == 0:
            return f"csv empty: {path}"
        return None

    def _probe_http(self, url: str) -> str | None:
        try:
            resp = requests.get(url, timeout=5)
            if resp.status_code >= 400:
                return f"http {url} -> {resp.status_code}"
            return None
        except requests.RequestException as exc:  # pragma: no cover
            return f"http {url}: {exc.__class__.__name__}"

    # ---- Airflow entrypoint -----------------------------------------

    def poke(self, context) -> bool:  # noqa: D401 - Airflow API
        problems: list[str] = []

        if self.mssql_conn_id:
            from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

            err = self._probe_sql(MsSqlHook(mssql_conn_id=self.mssql_conn_id), "mssql")
            if err:
                problems.append(err)

        if self.postgres_conn_id:
            from airflow.providers.postgres.hooks.postgres import PostgresHook

            err = self._probe_sql(PostgresHook(postgres_conn_id=self.postgres_conn_id), "postgres")
            if err:
                problems.append(err)

        for path in self.csv_paths:
            err = self._probe_csv(path)
            if err:
                problems.append(err)

        for url in self.http_health_urls:
            err = self._probe_http(url)
            if err:
                problems.append(err)

        if problems:
            self.log.info("DataSourceSensor not ready yet: %s", problems)
            return False
        self.log.info("All sources ready.")
        return True
