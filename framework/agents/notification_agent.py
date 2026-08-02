"""
framework/agents/notification_agent.py

Notification Agent
==================
Sends structured notifications across multiple channels when
pipeline events occur. Supports:
  - Slack (webhook)
  - Microsoft Teams (webhook)
  - Email (SMTP)
  - PagerDuty (Events API v2) — for FAILURE and HIGH_QUARANTINE

Notification types:
  LOAD_SUCCESS      — file loaded successfully into Bronze
  LOAD_FAILURE      — pipeline task failed
  HIGH_QUARANTINE   — quarantine rate exceeded threshold
  SCHEMA_DRIFT      — new or retyped columns detected
  UNMAPPED_COLUMNS  — columns with no Silver mapping
  PII_DETECTED      — suspected PII columns found
  HEALING_ACTION    — self-healing agent took corrective action
  DAILY_DIGEST      — scheduled summary of last 24h pipeline activity

Channel config is driven by environment variables — no credentials
in code. Each channel is independently enabled/disabled.

Usage:
    from framework.agents.notification_agent import NotificationAgent, NotificationType

    agent = NotificationAgent(snowflake_client=client)
    agent.notify(
        notification_type = NotificationType.LOAD_SUCCESS,
        context           = {"source_file": "plan_data.csv", "rows_loaded": 1500},
        batch_id          = "batch_20240101T020000",
    )
"""

from __future__ import annotations

import json
import os
import smtplib
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from enum import Enum
from typing import Any
from urllib import request as urllib_request
from urllib.error import URLError

from framework.common.logger import get_logger
from framework.common.snowflake_client import SnowflakeClient

log = get_logger(__name__)

_DATABASE      = "LAKEHOUSE_DB"
_CONFIG_SCHEMA = "CONFIG"
_NOTIF_TABLE   = "NOTIFICATION_LOG"

# ── Channel env var keys ───────────────────────────────────────
_SLACK_WEBHOOK_URL    = os.getenv("SLACK_WEBHOOK_URL")
_TEAMS_WEBHOOK_URL    = os.getenv("TEAMS_WEBHOOK_URL")
_EMAIL_SMTP_HOST      = os.getenv("EMAIL_SMTP_HOST")
_EMAIL_SMTP_PORT      = int(os.getenv("EMAIL_SMTP_PORT", "587"))
_EMAIL_SMTP_USER      = os.getenv("EMAIL_SMTP_USER")
_EMAIL_SMTP_PASSWORD  = os.getenv("EMAIL_SMTP_PASSWORD")
_EMAIL_FROM           = os.getenv("EMAIL_FROM", "lakehouse@yourcompany.com")
_EMAIL_TO             = os.getenv("EMAIL_TO", "")           # comma-separated
_PAGERDUTY_ROUTING_KEY = os.getenv("PAGERDUTY_ROUTING_KEY")

# Quarantine rate threshold that triggers HIGH_QUARANTINE notification
_QUARANTINE_ALERT_THRESHOLD = float(os.getenv("QUARANTINE_ALERT_THRESHOLD", "0.10"))


class NotificationType(str, Enum):
    LOAD_SUCCESS     = "LOAD_SUCCESS"
    LOAD_FAILURE     = "LOAD_FAILURE"
    HIGH_QUARANTINE  = "HIGH_QUARANTINE"
    SCHEMA_DRIFT     = "SCHEMA_DRIFT"
    UNMAPPED_COLUMNS = "UNMAPPED_COLUMNS"
    PII_DETECTED     = "PII_DETECTED"
    HEALING_ACTION   = "HEALING_ACTION"
    DAILY_DIGEST     = "DAILY_DIGEST"


@dataclass
class NotificationPayload:
    notification_type: NotificationType
    subject:           str
    body:              str
    severity:          str   # INFO | WARNING | ERROR | CRITICAL
    context:           dict[str, Any]


class NotificationAgent:
    """
    Sends pipeline event notifications across configured channels.

    Args:
        snowflake_client: Active SnowflakeClient for logging.
        database:         Snowflake database name.
    """

    def __init__(
        self,
        snowflake_client: SnowflakeClient,
        database: str = _DATABASE,
    ) -> None:
        self._client   = snowflake_client
        self._database = database.upper()

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    def notify(
        self,
        notification_type: NotificationType | str,
        context:           dict[str, Any],
        batch_id:          str = "",
        dry_run:           bool = False,
    ) -> None:
        """
        Build and send a notification for the given event type.

        Args:
            notification_type: Event that triggered the notification.
            context:           Dict of contextual data for message body.
            batch_id:          Pipeline run identifier.
            dry_run:           Build message but do not send.
        """
        if isinstance(notification_type, str):
            notification_type = NotificationType(notification_type)

        payload = self._build_payload(notification_type, context)

        log.info(
            "NotificationAgent.notify  type={type}  severity={sev}  dry_run={dry}",
            type = notification_type.value,
            sev  = payload.severity,
            dry  = dry_run,
        )

        if dry_run:
            log.info("[DRY RUN] Would send:\n{subject}\n{body}",
                     subject=payload.subject, body=payload.body)
            return

        results: dict[str, bool] = {}

        if _SLACK_WEBHOOK_URL:
            results["SLACK"] = self._send_slack(payload)

        if _TEAMS_WEBHOOK_URL:
            results["TEAMS"] = self._send_teams(payload)

        if _EMAIL_SMTP_HOST and _EMAIL_TO:
            results["EMAIL"] = self._send_email(payload)

        if _PAGERDUTY_ROUTING_KEY and payload.severity in ("ERROR", "CRITICAL"):
            results["PAGERDUTY"] = self._send_pagerduty(payload)

        if not results:
            log.warning(
                "No notification channels configured. "
                "Set SLACK_WEBHOOK_URL, TEAMS_WEBHOOK_URL, EMAIL_SMTP_HOST, "
                "or PAGERDUTY_ROUTING_KEY."
            )

        # Log every notification attempt to Snowflake
        for channel, success in results.items():
            self._log_notification(
                batch_id          = batch_id,
                notification_type = notification_type.value,
                channel           = channel,
                subject           = payload.subject,
                body_preview      = payload.body[:500],
                success           = success,
            )

    def notify_load_complete(
        self,
        batch_id:        str,
        source_file:     str,
        bronze_table:    str,
        rows_total:      int,
        rows_loaded:     int,
        rows_quarantined:int,
        quarantine_rate: float,
        entities:        list[str],
        pii_columns:     list[str] | None = None,
        unmapped_columns:list[str] | None = None,
        dry_run:         bool = False,
    ) -> None:
        """Convenience method for the most common notification: Bronze load complete."""
        ctx = {
            "source_file":      source_file,
            "bronze_table":     bronze_table,
            "rows_total":       rows_total,
            "rows_loaded":      rows_loaded,
            "rows_quarantined": rows_quarantined,
            "quarantine_rate":  f"{quarantine_rate:.1%}",
            "entities":         entities,
            "pii_columns":      pii_columns or [],
            "unmapped_columns": unmapped_columns or [],
        }
        self.notify(NotificationType.LOAD_SUCCESS, ctx, batch_id, dry_run)

        # Escalate if quarantine rate is high
        if quarantine_rate >= _QUARANTINE_ALERT_THRESHOLD:
            self.notify(NotificationType.HIGH_QUARANTINE, ctx, batch_id, dry_run)

        # Warn on PII
        if pii_columns:
            self.notify(
                NotificationType.PII_DETECTED,
                {**ctx, "pii_columns": pii_columns},
                batch_id,
                dry_run,
            )

    # ──────────────────────────────────────────────────────────
    # Payload builder
    # ──────────────────────────────────────────────────────────

    @staticmethod
    def _build_payload(
        notification_type: NotificationType,
        context: dict[str, Any],
    ) -> NotificationPayload:
        """Build subject, body, and severity for each notification type."""

        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

        if notification_type == NotificationType.LOAD_SUCCESS:
            subject  = f"[Lakehouse] ✅ Bronze load complete — {context.get('source_file','')}"
            severity = "INFO"
            body     = (
                f"*File:*            {context.get('source_file')}\n"
                f"*Bronze table:*    {context.get('bronze_table')}\n"
                f"*Entities:*        {', '.join(context.get('entities', []))}\n"
                f"*Rows total:*      {context.get('rows_total'):,}\n"
                f"*Rows loaded:*     {context.get('rows_loaded'):,}\n"
                f"*Rows quarantined:*{context.get('rows_quarantined'):,} "
                f"({context.get('quarantine_rate')})\n"
                + (f"*Unmapped cols:*   {context.get('unmapped_columns')}\n"
                   if context.get("unmapped_columns") else "")
                + f"*Time:*            {ts}"
            )

        elif notification_type == NotificationType.LOAD_FAILURE:
            subject  = f"[Lakehouse] ❌ Pipeline failure — {context.get('dag_id','')} / {context.get('task_id','')}"
            severity = "ERROR"
            body     = (
                f"*DAG:*         {context.get('dag_id')}\n"
                f"*Task:*        {context.get('task_id')}\n"
                f"*Run ID:*      {context.get('run_id')}\n"
                f"*Error:*       {context.get('error_message')}\n"
                f"*Time:*        {ts}\n\n"
                f"Review logs at: {context.get('log_url', 'Airflow UI')}"
            )

        elif notification_type == NotificationType.HIGH_QUARANTINE:
            subject  = f"[Lakehouse] ⚠️ High quarantine rate — {context.get('source_file','')}"
            severity = "WARNING"
            body     = (
                f"*File:*             {context.get('source_file')}\n"
                f"*Quarantine rate:*  {context.get('quarantine_rate')} "
                f"(threshold: {_QUARANTINE_ALERT_THRESHOLD:.0%})\n"
                f"*Rows quarantined:* {context.get('rows_quarantined'):,}\n"
                f"*Action required:*  Review BRONZE.QUARANTINE table\n"
                f"*Time:*             {ts}"
            )

        elif notification_type == NotificationType.SCHEMA_DRIFT:
            subject  = f"[Lakehouse] 🔀 Schema drift detected — {context.get('bronze_table','')}"
            severity = "WARNING"
            body     = (
                f"*Table:*          {context.get('bronze_table')}\n"
                f"*Drifted columns:* {context.get('drifted_columns')}\n"
                f"*Detail:*          {context.get('drift_detail')}\n"
                f"*Time:*            {ts}"
            )

        elif notification_type == NotificationType.UNMAPPED_COLUMNS:
            subject  = f"[Lakehouse] 🔍 Unmapped columns — {context.get('entity_name','')}"
            severity = "WARNING"
            body     = (
                f"*Entity:*          {context.get('entity_name')}\n"
                f"*Unmapped cols:*   {context.get('unmapped_columns')}\n"
                f"*Suggestions:*     {context.get('suggestion_count', 0)} generated by Mapping Agent\n"
                f"*Review at:*       CONFIG.MAPPING_SUGGESTIONS\n"
                f"*Time:*            {ts}"
            )

        elif notification_type == NotificationType.PII_DETECTED:
            subject  = f"[Lakehouse] 🔐 PII suspected — {context.get('source_file','')}"
            severity = "WARNING"
            body     = (
                f"*File:*       {context.get('source_file')}\n"
                f"*Entity:*     {context.get('entity_name','UNKNOWN')}\n"
                f"*PII columns:* {context.get('pii_columns')}\n"
                f"*Action:*     Review data handling policies for these columns\n"
                f"*Time:*       {ts}"
            )

        elif notification_type == NotificationType.HEALING_ACTION:
            subject  = f"[Lakehouse] 🔧 Self-healing action taken — {context.get('failure_type','')}"
            severity = "WARNING" if context.get("action_succeeded") else "ERROR"
            body     = (
                f"*Failure type:*  {context.get('failure_type')}\n"
                f"*Task:*          {context.get('dag_id')} / {context.get('task_id')}\n"
                f"*Action taken:*  {context.get('action_taken')}\n"
                f"*Succeeded:*     {'Yes' if context.get('action_succeeded') else 'No'}\n"
                f"*Detail:*        {context.get('action_detail')}\n"
                f"*Time:*          {ts}"
            )

        else:  # DAILY_DIGEST or unknown
            subject  = f"[Lakehouse] 📊 Daily pipeline digest — {ts[:10]}"
            severity = "INFO"
            body     = json.dumps(context, indent=2, default=str)

        return NotificationPayload(
            notification_type = notification_type,
            subject           = subject,
            body              = body,
            severity          = severity,
            context           = context,
        )

    # ──────────────────────────────────────────────────────────
    # Channel senders
    # ──────────────────────────────────────────────────────────

    def _send_slack(self, payload: NotificationPayload) -> bool:
        """Send to Slack via Incoming Webhook."""
        color_map = {
            "INFO":     "#36a64f",
            "WARNING":  "#ff9900",
            "ERROR":    "#cc0000",
            "CRITICAL": "#7b0000",
        }
        message = {
            "attachments": [{
                "color":     color_map.get(payload.severity, "#36a64f"),
                "title":     payload.subject,
                "text":      payload.body,
                "footer":    "Lakehouse Framework",
                "ts":        int(datetime.now(timezone.utc).timestamp()),
            }]
        }
        return self._post_webhook(_SLACK_WEBHOOK_URL, message, "Slack")

    def _send_teams(self, payload: NotificationPayload) -> bool:
        """Send to Microsoft Teams via Incoming Webhook."""
        color_map = {"INFO": "Good", "WARNING": "Warning", "ERROR": "Attention", "CRITICAL": "Attention"}
        message = {
            "@type":    "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "0078D7",
            "summary":    payload.subject,
            "sections": [{
                "activityTitle": payload.subject,
                "activityText":  payload.body.replace("\n", "\n\n"),
                "markdown":      True,
            }],
        }
        return self._post_webhook(_TEAMS_WEBHOOK_URL, message, "Teams")

    def _send_email(self, payload: NotificationPayload) -> bool:
        """Send via SMTP."""
        try:
            msg              = MIMEMultipart("alternative")
            msg["Subject"]   = payload.subject
            msg["From"]      = _EMAIL_FROM
            recipients       = [r.strip() for r in _EMAIL_TO.split(",") if r.strip()]
            msg["To"]        = ", ".join(recipients)

            text_part = MIMEText(payload.body, "plain")
            html_body = f"<pre style='font-family:monospace'>{payload.body}</pre>"
            html_part = MIMEText(html_body, "html")
            msg.attach(text_part)
            msg.attach(html_part)

            with smtplib.SMTP(_EMAIL_SMTP_HOST, _EMAIL_SMTP_PORT) as server:
                server.ehlo()
                server.starttls()
                if _EMAIL_SMTP_USER and _EMAIL_SMTP_PASSWORD:
                    server.login(_EMAIL_SMTP_USER, _EMAIL_SMTP_PASSWORD)
                server.sendmail(_EMAIL_FROM, recipients, msg.as_string())

            log.info("Email sent to {recipients}", recipients=recipients)
            return True
        except Exception as exc:
            log.error("Email send failed: {exc}", exc=exc)
            return False

    def _send_pagerduty(self, payload: NotificationPayload) -> bool:
        """Send a PagerDuty event via Events API v2."""
        severity_map = {"WARNING": "warning", "ERROR": "error", "CRITICAL": "critical"}
        event = {
            "routing_key":  _PAGERDUTY_ROUTING_KEY,
            "event_action": "trigger",
            "payload": {
                "summary":   payload.subject,
                "severity":  severity_map.get(payload.severity, "error"),
                "source":    "lakehouse-framework",
                "custom_details": payload.context,
            },
        }
        return self._post_webhook(
            "https://events.pagerduty.com/v2/enqueue",
            event,
            "PagerDuty",
        )

    @staticmethod
    def _post_webhook(url: str | None, payload: dict, channel: str) -> bool:
        """Generic JSON POST to a webhook URL."""
        if not url:
            return False
        try:
            data = json.dumps(payload).encode("utf-8")
            req  = urllib_request.Request(
                url,
                data    = data,
                headers = {"Content-Type": "application/json"},
                method  = "POST",
            )
            with urllib_request.urlopen(req, timeout=10) as resp:
                success = resp.status < 300
            log.info("{channel} notification sent (status {s}).", channel=channel, s=resp.status)
            return success
        except (URLError, Exception) as exc:
            log.error("{channel} notification failed: {exc}", channel=channel, exc=exc)
            return False

    # ──────────────────────────────────────────────────────────
    # Persistence
    # ──────────────────────────────────────────────────────────

    def _log_notification(
        self,
        batch_id:          str,
        notification_type: str,
        channel:           str,
        subject:           str,
        body_preview:      str,
        success:           bool,
    ) -> None:
        """Write delivery record to CONFIG.NOTIFICATION_LOG."""
        try:
            self._client.execute_dml(
                f"""
                INSERT INTO {self._database}.{_CONFIG_SCHEMA}.{_NOTIF_TABLE}
                    (BATCH_ID, NOTIFICATION_TYPE, CHANNEL, SUBJECT, MESSAGE_PREVIEW, STATUS)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    batch_id,
                    notification_type,
                    channel,
                    subject[:500],
                    body_preview,
                    "SENT" if success else "FAILED",
                ),
            )
        except Exception as exc:
            log.warning("Could not log notification to Snowflake: {exc}", exc=exc)
