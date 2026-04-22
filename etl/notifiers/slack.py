"""Lightweight notification helpers for pipeline run summaries."""

from __future__ import annotations

import json
import logging
import os
import smtplib
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import requests

log = logging.getLogger(__name__)


@dataclass
class RunSummary:
    dag_id: str
    run_id: str
    logical_date: str
    status: str
    rows_loaded: int
    started_at: str
    finished_at: str
    extra: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def write_audit_json(summary: RunSummary, audit_dir: str | Path) -> Path:
    audit_path = Path(audit_dir)
    audit_path.mkdir(parents=True, exist_ok=True)
    out = audit_path / f"{summary.dag_id}_{summary.run_id}.json"
    out.write_text(json.dumps(summary.as_dict(), indent=2, default=str), encoding="utf-8")
    return out


def post_slack(summary: RunSummary, webhook_url: str | None = None, timeout: float = 5.0) -> bool:
    url = webhook_url or os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        log.info("SLACK_WEBHOOK_URL not set; skipping Slack notification")
        return False
    payload = {
        "text": (
            f":white_check_mark: *{summary.dag_id}* finished "
            f"({summary.status}) for {summary.logical_date}: "
            f"{summary.rows_loaded} rows loaded."
        )
    }
    try:
        resp = requests.post(url, json=payload, timeout=timeout)
        resp.raise_for_status()
        return True
    except requests.RequestException as exc:  # pragma: no cover - network path
        log.warning("Slack notification failed: %s", exc)
        return False


def send_email_report(
    summary: RunSummary,
    audit_path: Path | None = None,
    timeout: float = 10.0,
) -> bool:
    """Send a run summary email. Skipped cleanly if SMTP env vars are missing."""
    subject = (
        f"[{summary.status.upper()}] {summary.dag_id} "
        f"{summary.logical_date} - {summary.rows_loaded} rows"
    )
    body_lines = [
        f"DAG:          {summary.dag_id}",
        f"Run ID:       {summary.run_id}",
        f"Logical date: {summary.logical_date}",
        f"Status:       {summary.status}",
        f"Started:      {summary.started_at}",
        f"Finished:     {summary.finished_at}",
        f"Rows loaded:  {summary.rows_loaded}",
        "",
        "Extra:",
        json.dumps(summary.extra, indent=2, default=str),
    ]
    return send_email(
        subject=subject,
        body="\n".join(body_lines),
        attachment_path=audit_path,
        timeout=timeout,
    )


def send_email(
    subject: str,
    body: str,
    attachment_path: Path | None = None,
    timeout: float = 10.0,
) -> bool:
    """Send a plain-text email via SMTP. No-op if SMTP env vars are missing."""
    host = os.environ.get("SMTP_HOST")
    port_raw = os.environ.get("SMTP_PORT", "0") or "0"
    try:
        port = int(port_raw)
    except ValueError:
        port = 0
    to_addrs = [a.strip() for a in os.environ.get("EMAIL_TO", "").split(",") if a.strip()]
    from_addr = os.environ.get("EMAIL_FROM") or os.environ.get("SMTP_USER")

    if not (host and port and to_addrs and from_addr):
        log.info("SMTP_* / EMAIL_TO not set; skipping email notification")
        return False

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_addr
    msg["To"] = ", ".join(to_addrs)
    msg.set_content(body)

    if attachment_path and Path(attachment_path).is_file():
        msg.add_attachment(
            Path(attachment_path).read_bytes(),
            maintype="application",
            subtype="json",
            filename=Path(attachment_path).name,
        )

    user = os.environ.get("SMTP_USER")
    password = os.environ.get("SMTP_PASSWORD")
    use_tls = os.environ.get("SMTP_STARTTLS", "true").lower() in ("1", "true", "yes")

    try:
        with smtplib.SMTP(host, port, timeout=timeout) as smtp:
            smtp.ehlo()
            if use_tls:
                smtp.starttls()
                smtp.ehlo()
            if user and password:
                smtp.login(user, password)
            smtp.send_message(msg)
        log.info("Email sent to %s (subject=%s)", ", ".join(to_addrs), subject)
        return True
    except (OSError, smtplib.SMTPException) as exc:  # pragma: no cover - network
        log.warning("Email notification failed: %s", exc)
        return False


def now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()
