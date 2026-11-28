"""Telegram notifications for the IoT DAGs (no-op when the bot is not configured)."""
from __future__ import annotations

import logging
import os
from html import escape

import requests

log = logging.getLogger(__name__)


def send_telegram(text: str) -> bool:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        log.info("Telegram is not configured; message skipped:\n%s", text)
        return False
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=10,
        )
    except requests.RequestException as error:
        log.warning("Telegram request failed: %s", error)
        return False
    if not resp.ok:
        log.warning("Telegram HTTP %s: %s", resp.status_code, resp.text[:200])
    return resp.ok


def notify_failure(context) -> None:
    """Airflow on_failure_callback."""
    ti = context.get("ti") or context.get("task_instance")
    run_id = getattr(context.get("dag_run"), "run_id", "?")
    error = str(context.get("exception") or "unknown error")[:500]
    send_telegram(
        "🔴 <b>Airflow task failed</b>\n"
        f"DAG: <code>{escape(getattr(ti, 'dag_id', '?'))}</code>\n"
        f"Task: <code>{escape(getattr(ti, 'task_id', '?'))}</code>\n"
        f"Run: <code>{escape(run_id)}</code>\n"
        f"Error: {escape(error)}"
    )
