# Intelligence API

**Base URL:** `http://localhost:8000` (development) or your production endpoint.

Rule-based analysis over Redis usage/cost rollups: spend-delta decomposition, unit economics, catalog-priced what-if simulation, linear forecast, and optional revenue overlay (OpenMeter or admin POST). These endpoints do not enforce budgets and do not guarantee zero overspend.

**Auth:** Most endpoints require `X-API-Key` (`FLUXMETER_API_KEY`). Admin endpoints require `FLUXMETER_ADMIN_KEY`. See [api-reference.md](api-reference.md#authentication).

**Period format:** `YYYY-MM` (UTC calendar month), matching billing query periods.

---

## `GET /intelligence/root-cause`

Decompose spend change between two months by model, customer, and attribution dimensions. Each contributor's `share_of_total_delta_pct` is that row's delta divided by the total cost delta (a model row and a customer row can each show 100 when one model and one customer account for the whole change).

**Query parameters:**

| Parameter | Required | Description |
|-----------|----------|-------------|
| `period` | yes | Current month (`YYYY-MM`) |
| `baseline_period` | yes | Comparison month (`YYYY-MM`) |
| `scope` | no | `global` (default) or `customer:{customer_id}` |

```bash
curl -s "http://localhost:8000/intelligence/root-cause?period=2026-07&baseline_period=2026-06&scope=global" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

**Example response:**

```json
{
  "period": "2026-07",
  "baseline_period": "2026-06",
  "total_cost_usd": 140.0,
  "baseline_cost_usd": 100.0,
  "delta_usd": 40.0,
  "delta_pct": 40.0,
  "summary": "Cost +40.0% vs 2026-06. Top driver: model gpt-4o (100% of change).",
  "contributors": [
    {
      "dimension": "model",
      "key": "gpt-4o",
      "current_cost_usd": 100.0,
      "baseline_cost_usd": 60.0,
      "delta_usd": 40.0,
      "delta_pct": 66.66666666666666,
      "share_of_total_delta_pct": 100.0
    },
    {
      "dimension": "customer",
      "key": "c1",
      "current_cost_usd": 140.0,
      "baseline_cost_usd": 100.0,
      "delta_usd": 40.0,
      "delta_pct": 40.0,
      "share_of_total_delta_pct": 100.0
    }
  ]
}
```

---

## `GET /intelligence/unit-economics`

Per-customer revenue vs cost, margin, and rule-based recommendations.

Requires revenue data per customer (OpenMeter overlay or `POST /intelligence/revenue/{customer_id}`). Customers without revenue return `status: unknown_revenue`.

**Query parameters:**

| Parameter | Required | Description |
|-----------|----------|-------------|
| `period` | yes | Month to analyze (`YYYY-MM`) |

```bash
curl -s "http://localhost:8000/intelligence/unit-economics?period=2026-07" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

**Example response:**

```json
[
  {
    "customer_id": "cust_a",
    "period": "2026-07",
    "revenue_usd": 500.0,
    "cost_usd": 620.0,
    "margin_usd": -120.0,
    "margin_pct": -24.0,
    "status": "loss",
    "recommendation": "Customer losing money — suggest plan upgrade or usage cap"
  },
  {
    "customer_id": "cust_b",
    "period": "2026-07",
    "revenue_usd": null,
    "cost_usd": 45.0,
    "margin_usd": null,
    "margin_pct": null,
    "status": "unknown_revenue",
    "recommendation": "Connect revenue (OpenMeter overlay or POST /intelligence/revenue)"
  }
]
```

---

## `POST /intelligence/simulate`

What-if scenario simulation. Catalog-priced arithmetic only — no Redis writes and no live traffic.

**Scenario types:**

| `scenario` | Required fields |
|------------|-----------------|
| `model_switch` | `input_tokens`, `output_tokens`, `from_model`, `to_model`; optional `monthly_occurrences` (default 1) |
| `prompt_reduction` | `cost_usd`, `input_reduction_pct` |
| `token_grant` | `cost_usd`, `grant_tokens`, `signup_lift_pct`, `avg_revenue_per_customer_usd`, `customer_count` |

### Model switch (e.g. GPT-4o → Claude)

```bash
curl -s -X POST "http://localhost:8000/intelligence/simulate" \
  -H "X-API-Key: $FLUXMETER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "scenario": "model_switch",
    "input_tokens": 1000000,
    "output_tokens": 500000,
    "from_model": "gpt-4o",
    "to_model": "claude-sonnet-4",
    "monthly_occurrences": 1
  }' | jq .
```

### Prompt reduction

```bash
curl -s -X POST "http://localhost:8000/intelligence/simulate" \
  -H "X-API-Key: $FLUXMETER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "scenario": "prompt_reduction",
    "cost_usd": 800.0,
    "input_reduction_pct": 20
  }' | jq .
```

### Token promo (signup grant)

```bash
curl -s -X POST "http://localhost:8000/intelligence/simulate" \
  -H "X-API-Key: $FLUXMETER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "scenario": "token_grant",
    "cost_usd": 50.0,
    "grant_tokens": 100000,
    "signup_lift_pct": 5,
    "avg_revenue_per_customer_usd": 29.0,
    "customer_count": 200
  }' | jq .
```

**Example response (model_switch):**

```json
{
  "scenario": "model_switch",
  "annual_savings_usd": -36.0,
  "annual_profit_delta_usd": null,
  "notes": "Switch gpt-4o → claude-sonnet-4: $7.50/mo → $10.50/mo ($-3.00/mo)"
}
```

Returns `400` if required fields for the chosen scenario are missing. The example above is the current catalog (`config/pricing.json`) for 1,000,000 input + 500,000 output tokens: gpt-4o $2.50/$10.00 per million ($7.50) vs claude-sonnet-4 $3.00/$15.00 per million ($10.50). Annual figure is monthly delta × 12.

---

## `POST /intelligence/revenue/{customer_id}` (admin)

Manually set revenue for a customer/period when no billing overlay is connected.

**Auth:** Admin key (`FLUXMETER_ADMIN_KEY`)

**Request body:**

```json
{
  "period": "2026-07",
  "revenue_usd": 500.0
}
```

```bash
curl -s -X POST "http://localhost:8000/intelligence/revenue/cust_a" \
  -H "X-API-Key: $FLUXMETER_ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"period": "2026-07", "revenue_usd": 500.0}' | jq .
```

**Response:** `200 OK`

```json
{"status": "ok"}
```

---

## `POST /intelligence/import/openmeter` (admin)

Import revenue events from an OpenMeter export payload. Non-revenue events are counted in `ignored_rows`.

**Auth:** Admin key

**Query parameters:**

| Parameter | Required | Description |
|-----------|----------|-------------|
| `period` | no* | Month (`YYYY-MM`); required if omitted from body |

\* `period` must appear in the JSON body or as a query parameter.

**Request body:**

```json
{
  "period": "2026-07",
  "events": [
    {
      "subject": "revenue",
      "customerId": "cust_a",
      "value": 500.0
    }
  ]
}
```

```bash
curl -s -X POST "http://localhost:8000/intelligence/import/openmeter?period=2026-07" \
  -H "X-API-Key: $FLUXMETER_ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      {"subject": "revenue", "customerId": "cust_a", "value": 500.0},
      {"subject": "usage", "customerId": "cust_a", "value": 1200}
    ]
  }' | jq .
```

**Response:** `200 OK`

```json
{
  "revenue_rows": 1,
  "ignored_rows": 1
}
```

---

## `GET /intelligence/summary`

Root-cause headline plus customers whose revenue − cost is negative for the period.

**Query parameters:**

| Parameter | Required | Description |
|-----------|----------|-------------|
| `period` | yes | Current month (`YYYY-MM`) |
| `baseline_period` | yes | Comparison month (`YYYY-MM`) |

```bash
curl -s "http://localhost:8000/intelligence/summary?period=2026-07&baseline_period=2026-06" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

**Example response:**

```json
{
  "headline": "Cost +40.0% vs 2026-06. Top driver: model gpt-4o (100% of change). 1 customer(s) unprofitable in 2026-07.",
  "root_cause_summary": "Cost +40.0% vs 2026-06. Top driver: model gpt-4o (100% of change).",
  "loss_customers": [
    {
      "customer_id": "c1",
      "period": "2026-07",
      "revenue_usd": 80.0,
      "cost_usd": 140.0,
      "margin_usd": -60.0,
      "margin_pct": -75.0,
      "status": "loss",
      "recommendation": "Customer losing money — suggest plan upgrade or usage cap"
    }
  ]
}
```

---

## Phase 6 — Intelligence v1.0 (3.1.0)

### `GET /intelligence/pricing-recommendations`

Rule-based pricing actions with annual ROI (price increase, model switch).

```bash
curl -s "http://localhost:8000/intelligence/pricing-recommendations?period=2026-07" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

### `GET /intelligence/profitability`

Cross-customer margin overview, product breakdown, multi-month trend.

```bash
curl -s "http://localhost:8000/intelligence/profitability?period=2026-07&months=3" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

### `GET /intelligence/forecast`

Linear spend forecast vs a budget figure (`on_track` | `at_risk` | `over_budget` | `no_budget`).

For `scope=customer:{id}`, `budget_usd` is that customer's Redis `initial_balance_usd` (tenant-prefixed when the API key has a tenant). For `scope=global`, it is `budget:global:initial_balance_usd` — the same Budget key as `POST /budget/global`, not a sum of per-customer wallets. In both cases it is not remaining balance and not `initial_balance + topups`. If that key is unset, status is `no_budget`.

Forecast is month-to-date cost divided by `max(days with data, current UTC day, 1)`, times remaining days in the month. `at_risk` is forecast > 85% of that budget; `over_budget` is forecast > 100%. This is an extrapolation, not an enforcement signal, and does not guarantee zero overspend.

```bash
curl -s "http://localhost:8000/intelligence/forecast?period=2026-11&scope=customer:cust_a" \
  -H "X-API-Key: $FLUXMETER_API_KEY" | jq .
```

**Example response** (seeded: $10/day for 29 days of 2026-11, `initial_balance_usd=400`):

```json
{
  "period": "2026-11",
  "scope": "customer:cust_a",
  "mtd_cost_usd": 290.0,
  "forecast_eom_cost_usd": 300.0,
  "budget_usd": 400.0,
  "variance_usd": -100.0,
  "status": "on_track",
  "summary": "Forecast EOM $300.00 on track vs budget $400.00"
}
```

### `GET /intelligence/report`

Finance/CEO export — `format=json` (default) or `format=markdown`.

```bash
curl -s "http://localhost:8000/intelligence/report?period=2026-07&baseline_period=2026-06&format=markdown" \
  -H "X-API-Key: $FLUXMETER_API_KEY"
```

### `POST /intelligence/alerts/webhook` (admin)

Configure a webhook URL for threshold/rule-based signals (`INTEL_COST_SPIKE`, `INTEL_MARGIN_LOSS`, `INTEL_FORECAST_RISK`). These are not statistical anomaly detectors.

| Signal | Rule |
|--------|------|
| `INTEL_COST_SPIKE` | Global month-to-date cost vs the **full previous calendar month**, when the increase is strictly greater than `INTEL_COST_SPIKE_PCT` (default 25). Because the current month is always partial, the threshold can be crossed late in the month, or not at all. |
| `INTEL_MARGIN_LOSS` | Customers whose revenue − cost is negative and who were not already in that set. Customers without revenue overlay stay `unknown_revenue` and are never treated as loss. |
| `INTEL_FORECAST_RISK` | Global forecast status is `at_risk` or `over_budget`. Global budget is `POST /budget/global` (`budget:global:initial_balance_usd`); without that key the status stays `no_budget` and this signal does not fire. |

```bash
curl -s -X POST "http://localhost:8000/intelligence/alerts/webhook" \
  -H "X-API-Key: $FLUXMETER_ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://hooks.example.com/intel","secret":"whsec_..."}'
```

Or set env: `FLUXMETER_INTEL_WEBHOOK_URL`, `FLUXMETER_INTEL_WEBHOOK_SECRET`. POST starts the background worker if it is not already running. The worker polls every 300s (`INTEL_ALERT_INTERVAL_SEC`) and sends each alert type at most once per billing period.

Intelligence unit tests cover detectors, forecast, simulation, `deliver_pending_intel_alerts`, and that POST starts the loop once (stubbed `intel_alert_loop`). `test_intel_alert_worker_delivers` still inlines `collect_alerts` rather than sleeping in the async loop.

---

## Data sources

| Source | Provides |
|--------|----------|
| FluxMeter native (HTTP → Kafka → Flink) | Usage, cost rollups, model/dim attribution |
| OpenMeter overlay | Revenue per customer via `/import/openmeter` |
| Manual admin POST | Revenue per customer via `/revenue/{customer_id}` |

See also: [api-reference.md](api-reference.md) · [OpenAPI spec](../spec/openapi/openapi.yaml)
