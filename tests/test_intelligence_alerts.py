import sys
sys.path.insert(0, "api")

import fakeredis
from intelligence.alerts import (
    alert_debounce_key,
    collect_alerts,
    commit_margin_loss_snapshot,
    detect_cost_spike,
    detect_forecast_risk,
    detect_margin_loss,
    mark_alert_sent,
    should_send_alert,
)
from intelligence.revenue_store import set_revenue
from usage_buckets import rollup_day_key, rollup_month_key


def _seed(r, cid, period, cost):
    r.hset(rollup_month_key(cid, period), mapping={
        "cost_usd": str(cost), "event_count": "1", "total_tokens": "10",
        "input_tokens": "5", "output_tokens": "5",
    })


def test_detect_cost_spike():
    r = fakeredis.FakeRedis(decode_responses=True)
    _seed(r, "c1", "2026-06", 100)
    _seed(r, "c1", "2026-07", 150)
    alert = detect_cost_spike(r, period="2026-07")
    assert alert is not None
    assert alert.type == "INTEL_COST_SPIKE"


def test_detect_margin_loss_new_customer():
    r = fakeredis.FakeRedis(decode_responses=True)
    _seed(r, "lossy", "2026-07", 620)
    set_revenue(r, "lossy", "2026-07", revenue_usd=500.0)
    alert = detect_margin_loss(r, period="2026-07")
    assert alert is not None
    assert "lossy" in alert.summary


def test_alert_debounce():
    r = fakeredis.FakeRedis(decode_responses=True)
    assert should_send_alert(r, "INTEL_COST_SPIKE", "2026-07")
    mark_alert_sent(r, "INTEL_COST_SPIKE", "2026-07")
    assert not should_send_alert(r, "INTEL_COST_SPIKE", "2026-07")


def test_alert_debounce_covers_billing_period():
    r = fakeredis.FakeRedis(decode_responses=True)
    mark_alert_sent(r, "INTEL_COST_SPIKE", "2099-01")
    ttl = r.ttl(alert_debounce_key("INTEL_COST_SPIKE", "2099-01"))
    assert ttl > 86400 * 30


def _seed_day(r, cid, date, cost):
    r.hset(rollup_day_key(cid, date), mapping={
        "cost_usd": str(cost), "event_count": "1", "total_tokens": "10",
        "input_tokens": "5", "output_tokens": "5",
    })


def test_detect_forecast_risk_fires_when_over_budget():
    r = fakeredis.FakeRedis(decode_responses=True)
    for day in range(1, 20):
        _seed_day(r, "c1", f"2026-07-{day:02d}", 10.0)
    r.set("budget:global:initial_balance_usd", "50")
    alert = detect_forecast_risk(r, period="2026-07")
    assert alert is not None
    assert alert.type == "INTEL_FORECAST_RISK"


def test_detect_forecast_risk_does_not_fire_without_budget():
    r = fakeredis.FakeRedis(decode_responses=True)
    for day in range(1, 20):
        _seed_day(r, "c1", f"2026-07-{day:02d}", 10.0)
    alert = detect_forecast_risk(r, period="2026-07")
    assert alert is None


def test_detect_margin_loss_does_not_snapshot_before_commit():
    r = fakeredis.FakeRedis(decode_responses=True)
    _seed(r, "lossy", "2026-07", 620)
    set_revenue(r, "lossy", "2026-07", revenue_usd=500.0)
    alert = detect_margin_loss(r, period="2026-07")
    assert alert is not None
    assert r.get("intel:snapshot:loss_customers:2026-07") is None
    again = detect_margin_loss(r, period="2026-07")
    assert again is not None
    commit_margin_loss_snapshot(r, period="2026-07")
    assert detect_margin_loss(r, period="2026-07") is None


def test_collect_alerts():
    r = fakeredis.FakeRedis(decode_responses=True)
    _seed(r, "c1", "2026-06", 100)
    _seed(r, "c1", "2026-07", 200)
    alerts = collect_alerts(r, period="2026-07")
    assert any(a.type == "INTEL_COST_SPIKE" for a in alerts)
