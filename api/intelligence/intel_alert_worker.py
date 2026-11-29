"""Background intelligence alert delivery loop."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import redis

from intelligence.alerts import (
    alert_to_payload,
    collect_alerts,
    commit_margin_loss_snapshot,
    get_webhook_config,
    mark_alert_sent,
    should_send_alert,
)
from pricing_loader import billing_period_month
from webhook_deliver import deliver_webhook

logger = logging.getLogger(__name__)

INTERVAL_SEC = int(__import__("os").getenv("INTEL_ALERT_INTERVAL_SEC", "300"))

_loop_task: asyncio.Task | None = None


def deliver_pending_intel_alerts(r: redis.Redis) -> None:
    url, secret = get_webhook_config(r)
    if not url:
        return

    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    period = billing_period_month(now_ms)
    for alert in collect_alerts(r, period=period):
        if not should_send_alert(r, alert.type, period):
            continue
        payload = alert_to_payload(alert)
        payload["timestamp"] = now_ms
        ok = deliver_webhook(url, secret, payload)
        if ok:
            mark_alert_sent(r, alert.type, period)
            if alert.type == "INTEL_MARGIN_LOSS":
                commit_margin_loss_snapshot(r, period)
            logger.info("Intel alert sent: %s %s", alert.type, period)
        else:
            logger.error("Intel alert delivery failed: %s", alert.type)


def ensure_intel_alert_loop(r: redis.Redis) -> asyncio.Task:
    """Start the alert loop if it is not already running."""
    global _loop_task
    if _loop_task is not None and not _loop_task.done():
        return _loop_task
    _loop_task = asyncio.create_task(intel_alert_loop(r))
    return _loop_task


async def intel_alert_loop(r: redis.Redis):
    logger.info("Intelligence alert worker started (interval=%ds)", INTERVAL_SEC)
    while True:
        try:
            await asyncio.sleep(INTERVAL_SEC)
            deliver_pending_intel_alerts(r)
        except Exception as e:
            logger.error("Intel alert loop error: %s", e)
            await asyncio.sleep(5)
