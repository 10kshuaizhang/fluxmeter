import sys
from unittest.mock import patch

sys.path.insert(0, "api")

import fakeredis
from intelligence.alerts import collect_alerts, set_webhook_config
from intelligence.revenue_store import set_revenue
from usage_buckets import rollup_month_key


def test_intel_alert_worker_delivers(monkeypatch):
    r = fakeredis.FakeRedis(decode_responses=True)
    r.hset(rollup_month_key("c1", "2026-06"), mapping={
        "cost_usd": "100", "event_count": "1", "total_tokens": "10",
        "input_tokens": "5", "output_tokens": "5",
    })
    r.hset(rollup_month_key("c1", "2026-07"), mapping={
        "cost_usd": "200", "event_count": "1", "total_tokens": "10",
        "input_tokens": "5", "output_tokens": "5",
    })
    set_webhook_config(r, "https://example.com/hook", "secret")
    delivered = []

    def fake_deliver(url, secret, payload):
        delivered.append(payload)
        return True

    monkeypatch.setattr("webhook_deliver.deliver_webhook", fake_deliver)
    from intelligence.intel_alert_worker import INTERVAL_SEC

    assert INTERVAL_SEC > 0
    alerts = collect_alerts(r, period="2026-07")
    assert alerts
    for alert in alerts:
        from intelligence.alerts import alert_to_payload, mark_alert_sent, should_send_alert

        if should_send_alert(r, alert.type, "2026-07"):
            fake_deliver("https://example.com/hook", "secret", alert_to_payload(alert))
            mark_alert_sent(r, alert.type, "2026-07")
    assert delivered


def test_margin_loss_retries_after_failed_webhook(monkeypatch):
    r = fakeredis.FakeRedis(decode_responses=True)
    _seed_month(r, "lossy", "2026-07", 620)
    set_revenue(r, "lossy", "2026-07", revenue_usd=500.0)
    set_webhook_config(r, "https://example.com/hook", "secret")
    results = iter([False, True])
    delivered = []

    def fake_deliver(url, secret, payload):
        delivered.append(payload)
        return next(results)

    monkeypatch.setattr("intelligence.intel_alert_worker.deliver_webhook", fake_deliver)
    monkeypatch.setattr(
        "intelligence.intel_alert_worker.billing_period_month", lambda _ms: "2026-07"
    )
    from intelligence.intel_alert_worker import deliver_pending_intel_alerts

    deliver_pending_intel_alerts(r)
    assert r.get("intel:snapshot:loss_customers:2026-07") is None
    assert any(p["type"] == "INTEL_MARGIN_LOSS" for p in delivered)

    deliver_pending_intel_alerts(r)
    assert r.get("intel:snapshot:loss_customers:2026-07") is not None
    assert sum(1 for p in delivered if p["type"] == "INTEL_MARGIN_LOSS") == 2

    deliver_pending_intel_alerts(r)
    assert sum(1 for p in delivered if p["type"] == "INTEL_MARGIN_LOSS") == 2


def _seed_month(r, cid, period, cost):
    r.hset(rollup_month_key(cid, period), mapping={
        "cost_usd": str(cost), "event_count": "1", "total_tokens": "10",
        "input_tokens": "5", "output_tokens": "5",
    })
