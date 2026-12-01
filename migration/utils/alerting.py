"""Replacement for %sendmail: job notifications via AWS SNS (or a log sink).

SAS jobs called %sendmail(to=&EMAIL_ONCALL, subject=..., body=...). The
PySpark jobs call ``send_alert`` instead. In PROD it publishes to an SNS
topic per distribution list (email subscriptions live on the topic, not in
code). In LOCAL it logs the alert, as the container's sendmail shim did.
Databricks job-level failure notifications are configured in the workflow
(Phase 5); this helper covers in-job messages (exception thresholds, batch
summaries).

Backend selection: ``ALERT_BACKEND`` = ``log`` | ``sns``  (default: ``sns``
in PROD, ``log`` otherwise). Topic: ``ALERT_TOPIC_<LIST>`` for each list,
for example ALERT_TOPIC_ONCALL. Falls back to ``ALERT_TOPIC_ARN``.
"""
from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

log = logging.getLogger("migration.alerting")

SEVERITIES = ("INFO", "WARNING", "ERROR", "CRITICAL")


@dataclass
class Alert:
    to: str
    subject: str
    body: str = ""
    severity: str = "INFO"
    job: str = ""
    attributes: dict[str, str] = field(default_factory=dict)
    sent_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class AlertError(RuntimeError):
    pass


def _list_name(settings, to: str) -> str:
    if settings is not None:
        if to == settings.email_oncall:
            return "ONCALL"
        if to == settings.email_dl:
            return "DL"
    return "DEFAULT"


def _topic_arn(list_name: str) -> str:
    arn = os.environ.get(f"ALERT_TOPIC_{list_name}") or os.environ.get("ALERT_TOPIC_ARN")
    if not arn:
        raise AlertError(f"no SNS topic configured (ALERT_TOPIC_{list_name} / ALERT_TOPIC_ARN)")
    return arn


def send_alert(settings, to: str, subject: str, body: str = "", severity: str = "INFO",
               job: str = "", backend: str | None = None, sns_client=None) -> Alert:
    """%sendmail(to=, subject=, body=) -> Alert. Raises AlertError if the backend fails."""
    severity = severity.upper()
    if severity not in SEVERITIES:
        raise ValueError(f"severity must be one of {SEVERITIES}")
    if not to:
        raise ValueError("to= is required")
    alert = Alert(to=to, subject=subject, body=body, severity=severity, job=job)
    env = getattr(settings, "environment", "LOCAL")
    backend = (backend or os.environ.get("ALERT_BACKEND") or ("sns" if env == "PROD" else "log")).lower()

    if backend == "log":
        level = logging.ERROR if severity in ("ERROR", "CRITICAL") else logging.INFO
        log.log(level, "[alert] to=%s severity=%s subject=%s", to, severity, subject)
        return alert
    if backend != "sns":
        raise ValueError(f"unknown ALERT_BACKEND {backend!r}")

    list_name = _list_name(settings, to)
    if sns_client is None:
        import boto3
        sns_client = boto3.client("sns", region_name=os.environ.get("AWS_REGION", "us-east-1"))
    try:
        sns_client.publish(
            TopicArn=_topic_arn(list_name),
            Subject=subject[:100],  # SNS email subject limit
            Message=json.dumps(asdict(alert)) if body == "" else f"{body}\n\n{json.dumps(asdict(alert))}",
            MessageAttributes={
                "severity": {"DataType": "String", "StringValue": severity},
                "recipients": {"DataType": "String", "StringValue": to},
                "job": {"DataType": "String", "StringValue": job or "-"},
            },
        )
    except AlertError:
        raise
    except Exception as e:  # noqa: BLE001 - surface any transport failure
        raise AlertError(f"SNS publish failed: {e}") from e
    alert.attributes["list"] = list_name
    return alert


def notify(settings, to: str, subject: str, body: str = "", severity: str = "INFO", job: str = "",
           **kw) -> bool:
    """%sendmail inside a job step. A transport failure (AlertError) is logged, not raised: the
    step's data outputs are already written, so a dead mail/SNS endpoint must neither fail nor
    re-run the step. Returns whether the alert was sent. Bad arguments still raise."""
    try:
        send_alert(settings, to=to, subject=subject, body=body, severity=severity, job=job, **kw)
        return True
    except AlertError as e:
        log.error("alert NOT sent (to=%s subject=%s): %s", to, subject, e)
        return False
