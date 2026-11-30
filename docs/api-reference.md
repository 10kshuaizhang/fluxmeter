# API Reference

**Website:** [fluxmeter.dev](https://fluxmeter.dev) · **OpenAPI:** [`spec/openapi/openapi.yaml`](../spec/openapi/openapi.yaml) · **Integrations:** [integrations.md](integrations.md)

Base URL: `http://localhost:8000` (development) or your production endpoint.

Interactive docs: `GET /docs` (Swagger UI)

---

## Health

### `GET /health`

Liveness check for the API process (does not probe Redis/Kafka).

**Response:** `200 OK`
```json
{"status": "ok"}
```

### `GET /ready`

Returns `200` only when Redis is reachable and a causal readiness probe is acknowledged by Kafka and then observed by the Flink consumer. Use this endpoint for load-balancer readiness.

---

## Authentication

Most endpoints require the `X-API-Key` header.

| Key | Env var | Access |
|-----|---------|--------|
| Global read | `FLUXMETER_API_KEY` | Usage, ingest (demo), check, pricing |
| Admin | `FLUXMETER_ADMIN_KEY` | Budget set/topup, rerate, reserve/reconcile, webhooks, pricing PUT |
| Customer-scoped | Created via `POST /admin/customers/{id}/api-keys` | Ingest/check/usage for **that customer only** |

Demo mode (`FLUXMETER_AUTH_OPTIONAL=true` in `docker-compose.yml`) allows unauthenticated access when keys are not configured. The production overlay sets `FLUXMETER_AUTH_OPTIONAL=false`.

**Errors:** `401` invalid/missing key · `403` customer key does not match `customerId` in request

---

## Ingest

### `POST /ingest`

The sole public usage-event entrance. FluxMeter authenticates the request, creates a trusted envelope, and returns `202` only after Kafka acknowledges the record and the tenant-scoped event identity is finalized.

**Auth:** API key or customer-scoped key (must match `customerId`)

**Request body:**
```json
{
  "customerId": "cust_123",
  "modelId": "gpt-4o",
  "provider": "openai",
  "inputTokens": 1250,
  "outputTokens": 847,
  "cacheReadTokens": 200,
  "cacheWriteTokens": 0,
  "reasoningTokens": 0,
  "embeddingTokens": 0,
  "eventId": "example-completion-001",
  "requestId": "chatcmpl-abc123",
  "spanId": "span_7f3a",
  "parentSpanId": "span_parent_42",
  "sessionId": "sess_123",
  "latencyMs": 1340,
  "environment": "production",
  "reservationId": "c0ffee00-aaaa-bbbb-cccc-ddddeeeeffff",
  "reservedUsd": 0.05
}
```

**Required fields:** `customerId`, `modelId`

**Optional hold:** `reservationId` / `reservedUsd` from `POST /budget/{id}/reserve`. The server copies them onto the trusted envelope (not the billing payload) so Flink can release the hold when it deducts actual usage.

**Auto-generated if omitted:** `eventId` (UUID), `timestamp` (current time). An auto-generated ID is unique only to that HTTP attempt; supply a stable ID to make retries idempotent. FluxMeter SDKs and Gateway do this automatically. When `reservationId` is set, custody uses the stable identity `res:{reservationId}`.

**Response:** `202 Accepted`
```json
{"status": "accepted", "eventId": "example-completion-001"}
```

Identical retries within the same tenant with the same `eventId` and payload return `202` with `"idempotent": true` (no republish) for 30 days. Reusing an ID with a different payload returns `409`. A live claim returns retryable `503` (`event_pending`). An ACK timeout or finalize failure returns retryable `503` (`custody_uncertain`); a late Kafka callback reconciles that state. A definitive broker failure returns `503` (`kafka_unavailable`), Redis identity failure returns `503` (`identity_store_unavailable`), and bounded custody saturation returns `429` (`custody_overloaded`). Suspicious timestamps are acknowledged with `status: quarantined`.

**202 is custody, not settlement.** Usage and balance queries are eventually consistent: Flink normally projects accepted events within approximately 10–15 seconds, and longer under lag. A `quarantined` event is acknowledged into the quarantine topic and is **not** normal billable usage; investigate it before any authorized replay. By default, event timestamps more than 24 hours old or 5 minutes ahead are quarantined. Omit `timestamp` for a first trial; the server supplies current time. Use a new `eventId` for a new event and the same ID/payload for retries. The example ID above is illustrative; [the executable trial](quickstart.md) generates unique IDs.

---

### `POST /ingest/batch`

Ingest up to 1000 events in a single HTTP call.

**Request body:** Array of event objects (same schema as `/ingest`)
```json
[
  {"customerId": "cust_1", "modelId": "gpt-4o", "inputTokens": 500, "outputTokens": 150},
  {"customerId": "cust_2", "modelId": "claude-sonnet-4", "inputTokens": 2000, "outputTokens": 800}
]
```

**Responses:**
- `202` — all rows accepted/quarantined: `{"status":"accepted","results":[...]}`
- `207` — all rows rejected: `{"status":"rejected","results":[...]}`
- `207` — mix of success and failure: `{"status":"partial","results":[...]}`
- `409` — every row conflicted: `{"status":"conflict","results":[...]}`
- `429` — every row was overloaded: `{"status":"overloaded","results":[...]}` with `Retry-After`
- `503` — no accepted/quarantined rows and failures are not exclusively conflict, rejection, or overload: `{"status":"failed","results":[...]}` with `Retry-After`. This includes mixed rejected/conflict/retryable failures.

Each input is validated independently, so a malformed row does not block valid rows. Each `results[]` item is `{eventId, status, idempotent?, retryable?, message?}` where `status` is `accepted` | `quarantined` | `conflict` | `rejected` | `pending` | `failed` | `overloaded`. The HTTP batch boundary maps internal `unavailable` and `uncertain` outcomes to `failed`; neither is a batch wire status. Inspect each item’s `retryable` flag, not only the HTTP status. Retry retryable items with the same event IDs and unchanged payload; do not blindly resubmit rejected or conflicting items. Empty arrays return `202` with an empty `results`.

This is **not atomic whole-batch validation**: valid rows can enter custody when another row is rejected. The original Issue #3 whole-batch requirement remains unresolved; see [the acceptance status](issue-3-status.md).

**Error:** `400` if batch exceeds 1000 events.

---

## Usage Queries

### `GET /usage/global`

Global aggregated usage across all customers.

**Response:** `200 OK`
```json
{
  "total_events": 116477687,
  "total_tokens": 183397816737,
  "input_tokens": 98234000000,
  "output_tokens": 72163816737,
  "total_cost_usd": 649392.81,
  "last_window_end": 1718534400000
}
```

---

### `GET /usage/customer/{customer_id}/period/{period}`

Calendar-month usage for a customer (UTC `YYYY-MM`). Populated by Flink `RedisSink` period rollups.

**Response:** `200 OK`
```json
{
  "customer_id": "cust_42",
  "bucket": "2026-07",
  "total_tokens": 6603839,
  "input_tokens": 4201000,
  "output_tokens": 2102839,
  "cache_read_tokens": 21180,
  "reasoning_tokens": 543556,
  "event_count": 7972,
  "cost_usd": 26.71
}
```

**Error:** `404` if no usage in that month · `400` if period format invalid

---

### `GET /usage/customer/{customer_id}/day/{date}`

Daily usage for a customer (UTC `YYYY-MM-DD`).

**Response:** Same shape as period endpoint; `bucket` is the date string.

**Error:** `404` if no usage on that day · `400` if date format invalid

---

### `GET /usage/session/{session_id}`

Aggregated usage for a conversation/project session. Requires `sessionId` on ingest (Flink projects session counters).

**Response:** `200 OK`
```json
{
  "session_id": "sess_123",
  "customer_id": "cust_42",
  "total_tokens": 12500,
  "input_tokens": 8000,
  "output_tokens": 4500,
  "event_count": 12,
  "cost_usd": 0.18
}
```

**Error:** `404` if session not found (default TTL 90 days, `FLUXMETER_SESSION_TTL_SEC`)

---

### `GET /usage/customer/{customer_id}`

Per-customer usage breakdown.

**Response:** `200 OK`
```json
{
  "customer_id": "cust_42",
  "total_tokens": 6603839,
  "input_tokens": 4201000,
  "output_tokens": 2102839,
  "cache_read_tokens": 21180,
  "reasoning_tokens": 543556,
  "event_count": 7972,
  "cost_usd": 26.71
}
```

**Error:** `404` if customer has no usage data.

---

### `GET /usage/customer/{customer_id}/model/{model_id}`

Per-model usage for a specific customer.

**Response:** `200 OK`
```json
{
  "model_id": "gpt-4o",
  "total_tokens": 2002848,
  "input_tokens": 1200000,
  "output_tokens": 802848,
  "cost_usd": 9.99
}
```

**Error:** `404` if no usage for this customer/model combination.

---

### `GET /usage/span/{span_id}`

Aggregated cost and usage for an agent span (group of related LLM calls).

**Response:** `200 OK`
```json
{
  "span_id": "span_agent_42",
  "customer_id": "cust_1",
  "total_tokens": 18400,
  "call_count": 5,
  "cost_usd": 0.23,
  "duration_ms": 4200
}
```

**Error:** `404` if span not found (spans expire after 24 hours).

---

### `GET /usage/customer/{customer_id}/spans?limit=10`

Top N most expensive agent spans for a customer, sorted by cost descending.

**Query params:**
- `limit` (int, default 10): Number of spans to return

**Response:** `200 OK`
```json
[
  {"span_id": "span_agent_42", "cost_usd": 0.23},
  {"span_id": "span_agent_17", "cost_usd": 0.18}
]
```

Returns empty array if no spans found.

---

## Billing query guide

Map common product surfaces to API calls (all Redis-backed; no separate DB required):

| Product surface | Ingest field | Query |
|-----------------|--------------|-------|
| Account balance / lifetime spend | — | `GET /budget/{id}`, `GET /usage/customer/{id}` |
| Monthly statement | — | `GET /usage/customer/{id}/period/{YYYY-MM}` |
| Today's usage | — | `GET /usage/customer/{id}/day/{YYYY-MM-DD}` |
| Per-model lifetime | — | `GET /usage/customer/{id}/model/{model}` |
| One agent / task run | `parentSpanId` | `GET /usage/span/{id}` |
| Conversation / project | `sessionId` | `GET /usage/session/{id}` |
| Top expensive runs | `parentSpanId` | `GET /usage/customer/{id}/spans?limit=N` |

**Rollup bucket keys** (internal; populated by Flink sinks):

```
rollup:{customer_id}:period:{YYYY-MM}   # calendar month hash
rollup:{customer_id}:d:{YYYY-MM-DD}     # calendar day hash
session:{session_id}:*                  # session counters
span:{span_id}:*                        # agent run (24h TTL)
```

**Environment:**

| Variable | Default | Description |
|----------|---------|-------------|
| `FLUXMETER_SESSION_TTL_SEC` | `7776000` (90d) | Session counter TTL |
| `FLUXMETER_DAY_BUCKET_TTL_SEC` | `34560000` (~400d) | Daily rollup hash TTL |

Period/day buckets accumulate from deploy forward; no historical backfill. Flink projects **`sessionId`** and **`parentSpanId`** from HTTP-ingested events.

---

## Budget Management

### `GET /budget/{customer_id}`

Get current budget status.

**Response:** `200 OK`
```json
{
  "customer_id": "cust_42",
  "balance_usd": 23.41,
  "held_usd": 0.50,
  "effective_balance_usd": 22.91,
  "debt_usd": 0.0,
  "total_spent_usd": 26.59,
  "alert_threshold_usd": 5.0,
  "is_exhausted": false
}
```

| Field | Description |
|-------|-------------|
| `balance_usd` | Cash balance (only Flink Sink + topup/set mutate this) |
| `held_usd` | Sum of active streaming reserves |
| `effective_balance_usd` | `balance_usd - held_usd` (used by `/check`) |
| `debt_usd` | Overdraft recorded when window cost exceeds balance (balance floors at 0) |

**Error:** `404` if no budget configured for this customer.

---

### `POST /budget/{customer_id}`

Set or reset a customer's prepaid budget.

**Request body:**
```json
{
  "balance_usd": 50.0,
  "alert_threshold_usd": 5.0,
  "max_rpm": 100
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `balance_usd` | float | Yes | Prepaid balance |
| `alert_threshold_usd` | float | No | Alert when balance drops below this |
| `max_rpm` | int | No | Max requests per minute (rate limit) |

**Response:** `200 OK` — returns the budget status (same as GET).

---

### `POST /budget/{customer_id}/topup`

Add credits to a customer's balance.

**Query params:**
- `amount_usd` (float, required, must be > 0)

**Response:** `200 OK`
```json
{
  "customer_id": "cust_42",
  "new_balance_usd": 73.41,
  "added_usd": 50.0
}
```

**Error:** `400` if amount_usd <= 0. `404` if no budget configured.

---

## Guardrails

### `GET /budget/{customer_id}/check`

Pre-request admission check. Call BEFORE every LLM request and honor the result. It creates no reservation; latency depends on load and dependencies. On Redis failure, a recent cache entry may be used before the fail policy applies. Use reservations for estimated holds; checks and estimated streaming guards do not guarantee zero overspend.

Uses **effective balance** = `balance_usd - held_usd`. Active streaming reserves reduce what new calls can spend.

**Query params:**
- `estimated_cost_usd` (float, optional, default 0): Estimated cost of upcoming call

**Response:** `200 OK`
```json
{
  "allowed": true,
  "balance_usd": 23.41,
  "held_usd": 0.50,
  "effective_balance_usd": 22.91,
  "reason": "ok",
  "requests_this_minute": 5,
  "source": "redis"
}
```

**Possible `reason` values:**

| reason | meaning | action |
|--------|---------|--------|
| `ok` | All checks passed | Proceed with LLM call |
| `budget_exhausted` | Effective balance <= 0 | Reject request, return 402 to user |
| `insufficient_balance` | Effective balance < estimated_cost | Reject request |
| `rate_limited` | Exceeded max_rpm | Reject request, retry after 60s |
| `no_budget_configured` | No budget set (enforcement disabled) | Proceed |

`source` indicates which layer answered: `redis`, `cache`, or `policy` (fail-open/closed when Redis unavailable).

**Additional fields when rate limited:**
```json
{
  "allowed": false,
  "balance_usd": null,
  "reason": "rate_limited",
  "requests_this_minute": 100,
  "max_rpm": 100,
  "source": "redis"
}
```

---

### Streaming billing flow (Module 6)

Single-path deduction: **only the Flink Sink changes `balance_usd`**. Reserve/reconcile manage `held_usd` only. Flink also releases the matching named hold when that window settles.

```
Your app → GET /budget/cust_123/check
           → allowed: true → proceed
           → allowed: false → reject, return 402

Every LLM call (streaming and non-streaming):
  POST /budget/cust_123/reserve  → named hold (balance unchanged); response includes reservation_id
  → LLM call
  → POST /ingest {..., reservationId, reservedUsd}
  → Kafka → Flink (10s window) → Redis: deduct actual cost AND release that hold

Abort only (provider failed, no usage ingested):
  POST /budget/cust_123/reconcile?reservation_id=...  → releases the unused hold
```

Do **not** call `reconcile` immediately after `/ingest`. That would drop `held_usd` before Flink deducts `balance_usd` and let a tight loop overspend. Python `wrap(OpenAI())` attaches `reservationId` on track and leaves the hold for Flink.

**Do not** expect `balance_usd` to drop on `reserve` or rise on `reconcile`. Actual cost is applied when the aggregation window closes in `BudgetEnforcerSink`.

---

### `POST /budget/{customer_id}/reserve`

Open a named budget **hold** for the next LLM call (streaming or not). Increases `held_usd` only — does **not** deduct `balance_usd`. Returns `reservation_id`; pass it on the following `/ingest` so Flink can release the hold at settlement.

**Auth:** Admin key

**Query params:**
- `estimated_cost_usd` (float, required, must be > 0)
- `parent_span_id` (string, optional): When set and span has `POST /cap`, also reserves against span pool (`reason=hierarchy_reserve` on deny)

**Response:** `200 OK`
```json
{
  "allowed": true,
  "reservation_id": "c0ffee00-aaaa-bbbb-cccc-ddddeeeeffff",
  "balance_usd": 50.0,
  "held_usd": 0.50,
  "effective_balance_usd": 49.50,
  "reserved_usd": 0.50,
  "reason": "reserved",
  "span_held_usd": 0.50,
  "parent_span_id": "job_42"
}
```

If effective balance < estimate:
```json
{
  "allowed": false,
  "balance_usd": 50.0,
  "held_usd": 0.0,
  "effective_balance_usd": 0.30,
  "reason": "insufficient_balance"
}
```

---

### `POST /budget/{customer_id}/reconcile`

Release an **unused** hold (provider failed, or the call produced no ingest). Does **not** credit or debit `balance_usd`. After a successful `/ingest` with `reservationId`, this endpoint is a no-op for that hold: **Flink releases `held_usd` when it deducts actual usage**.

**Auth:** Admin key

**Query params:**
- `reserved_usd` (float): Amount originally reserved
- `actual_usd` (float, optional): Actual cost for your logs; not used to adjust balance
- `reservation_id` (string, optional): Named hold to abort; ignored once that hold has been ingested
- `parent_span_id` (string, optional): Release matching span hold when reserve used hierarchy

**Response:** `200 OK`
```json
{
  "balance_usd": 49.92,
  "held_usd": 0.0,
  "released_usd": 0.50,
  "reserved_usd": 0.50,
  "actual_usd": 0.08
}
```

---

### `POST /budget/{customer_id}/cap`

Set a hard spend cap on a **span** (agent run) or **session**. Enforced on `GET /budget/{id}/check` when the matching `parent_span_id` / `session_id` query param is supplied.

```bash
curl -X POST localhost:8000/budget/cust_123/cap \
  -H "X-API-Key: $FLUXMETER_ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"kind":"span","id":"job_42","max_cost_usd":1.0}'
```

`GET /budget/cust_123/check?estimated_cost_usd=0.05&parent_span_id=job_42` returns `reason=hierarchy_cap` when `spent + estimate > max`. Concurrent streaming reserves use `POST /reserve?parent_span_id=job_42` (`reason=hierarchy_reserve`).

---

### `POST /budget/{customer_id}/package`

Set prepaid token package allowance (Flink projection drawdown).

**Auth:** Admin key

```json
{"tokens": 1000000}
```

**Response:** `200 OK`
```json
{"customer_id": "cust_123", "tokens_remaining": 1000000}
```

### `GET /budget/{customer_id}/package`

Remaining prepaid token package balance.

**Auth:** API key (customer-scoped OK)

**Response:** `200 OK`
```json
{"customer_id": "cust_123", "tokens_remaining": 850000}
```

---

### `POST /admin/billing/{customer_id}/link`

Link FluxMeter customer to Stripe, Metronome, or Orb for built-in hourly/monthly export.

**Auth:** Admin key

```json
{"platform": "metronome", "external_customer_id": "mtr_customer_uuid"}
```

Env: `BILLING_EXPORT_TARGETS=stripe,metronome,orb`, plus platform API keys. See [integrations/stripe.md](integrations/stripe.md).

---

### `POST /admin/customers/{customer_id}/api-keys/{key_id}/budget`

Set daily/monthly spend caps on a reseller API key. Enforced on `/check` when the request uses that customer key.

```json
{"daily_budget_usd": 10.0, "monthly_budget_usd": 200.0}
```

Deny reasons: `api_key_daily_budget`, `api_key_monthly_budget`.

---

### `GET /usage/dim/{dim_key}/{dim_value}`

Usage for a whitelisted ingest metadata dimension (`FLUXMETER_USAGE_DIMS`, default `room_id,feature`).

Query: `period=YYYY-MM` (optional monthly slice).

```json
{"dim_key": "room_id", "dim_value": "room-42", "cost_usd": 12.5, "event_count": 100}
```

Ingest accepts `metadata` on `POST /ingest` (≤8 string keys, whitelist only).

---

### `POST /budget/{customer_id}/webhook`

Configure HTTPS webhook for budget alerts:

| `type` | When |
|--------|------|
| `BUDGET_WARN` | Spent ≥ 70% or 90% of `initial_balance + topups` (payload includes `warn_pct`, `spent_pct`) |
| `BUDGET_LOW` | `balance_usd` ≤ `alert_threshold_usd` |
| `BUDGET_EXHAUSTED` | Balance hits zero after Flink deduction |

Alerts are emitted by Flink to `budget-alerts` and delivered by `webhook-worker`. The default warning ladder crosses 70% and 90% spent.

**Auth:** Admin key

**Request body:**
```json
{
  "webhook_url": "https://your-app.com/hooks/fluxmeter",
  "webhook_secret": "optional-hmac-secret"
}
```

**Response:** `200 OK`
```json
{
  "customer_id": "cust_42",
  "webhook_url": "https://your-app.com/hooks/fluxmeter"
}
```

---

### `GET /budget/{customer_id}/webhook`

Return configured webhook URL for a customer.

**Auth:** Admin key

**Error:** `404` if webhook not configured.

---

## Pricing

Pricing is loaded from `config/pricing.json` (or classpath `pricing.json`). Flink uses `PRICING_FILE`; the API reads the same catalog for admission estimates.

### Pricing modes

| `pricing_mode` | Behavior |
|----------------|----------|
| `flat` (default) | Fixed `input_per_m` / `output_per_m` per model |
| `volume` | Monthly cumulative volume picks **one tier rate** for the entire event |
| `graduated` | Tokens split across tier boundaries within the event |

Catalog-level fields:

| Field | Default | Description |
|-------|---------|-------------|
| `volume_scope` | `customer_model` | Monthly meter key scope |
| `billing_period` | `calendar_month` | UTC calendar month reset |

**Example** (see [`contrib/pricing/tiered-example.json`](../contrib/pricing/tiered-example.json)):

```json
{
  "volume_scope": "customer_model",
  "billing_period": "calendar_month",
  "models": {
    "gpt-4o-mini": {
      "pricing_mode": "volume",
      "input_per_m": 0.15,
      "output_per_m": 0.60,
      "tiers": [
        { "up_to_tokens_m": 10, "input_per_m": 0.15, "output_per_m": 0.60 },
        { "up_to_tokens_m": null, "input_per_m": 0.10, "output_per_m": 0.40 }
      ]
    }
  }
}
```

- `up_to_tokens_m` is in **millions** of total tokens (all categories summed).
- Last tier must have `"up_to_tokens_m": null` (open-ended).
- Tier `up_to_tokens_m` values must be strictly increasing.

**Runtime:** Flink applies the catalog from `PRICING_FILE` (or Redis snapshot after admin upload + job restart). Monthly volume meters live in Redis under `…:period:{YYYY-MM}:volume_tokens`.

Production `config/pricing.json` remains flat — existing costs unchanged until you opt into a tier catalog.

### `GET /pricing`

Return current pricing catalog (Redis snapshot if set, else file).

**Auth:** API key

**Response:** `200 OK` — JSON matching `config/pricing.json` schema (`models`, `defaults`, `prefix_models`, optional `tiers`).

---

### `PUT /admin/pricing`

Upload pricing JSON to Redis (`pricing:current`). Flink restart or file sync may be needed for engine to pick up changes immediately.

**Auth:** Admin key

**Request body:** Full pricing catalog JSON

**Response:** `200 OK`
```json
{"status": "updated", "version": "1"}
```

---

### `POST /admin/pricing/validate`

Validate pricing JSON structure without applying.

**Auth:** Admin key

**Response:** `200 OK`
```json
{"status": "valid", "models": 11}
```

---

## Admin

### `POST /admin/customers/{customer_id}/api-keys`

Create a customer-scoped API key for ingest and check.

**Auth:** Admin key

**Response:** `200 OK`
```json
{
  "key_id": "uuid",
  "api_key": "fm_live_...",
  "customer_id": "cust_42"
}
```

Store `api_key` securely — it is not shown again. Use header: `X-API-Key: fm_live_...`

---

### `DELETE /admin/api-keys/{key_id}`

Revoke a customer API key.

**Auth:** Admin key

**Response:** `200 OK`
```json
{"key_id": "uuid", "revoked": true}
```

---

### `GET /admin/reconciliation`

Last balance reconciliation snapshot from `jobs/reconcile_balances.py`.

**Auth:** Admin key

**Response:** `200 OK`
```json
{
  "timestamp": 1718534400000,
  "customers_scanned": 120,
  "drift_count": 0,
  "drifts": []
}
```

Returns `{"status": "no_data"}` if the reconciliation job has not run yet.

Formula: `balance_usd` should equal `initial_balance + total_topup - total_deducted` (see Redis keys `budget:{id}:total_deducted_usd`).

---

## Re-Rating

**Flat models only (v2.4).** `/rerate/*` computes deltas from aggregate Redis token counters — it cannot reconstruct per-event tier placement. Models with `pricing_mode` `volume` or `graduated` return **`422 Unprocessable Entity`**. For tier price changes, replay events from Kafka (see [integrations.md](integrations.md#re-rating-and-tiered-pricing)).

### `POST /rerate/preview`

Preview the cost adjustment for a pricing change without applying it.

**Request body:**
```json
{
  "model_id": "gpt-4o",
  "old_input_price": 2.50,
  "new_input_price": 2.50,
  "old_output_price": 10.00,
  "new_output_price": 5.00
}
```

Prices are per million tokens.

**Response:** `200 OK`
```json
{
  "model_id": "gpt-4o",
  "customers_affected": 847,
  "total_adjustment_usd": -4231.50,
  "adjustments": [
    {"customer_id": "cust_1", "input_tokens": 5000000, "output_tokens": 2000000, "adjustment_usd": -10.0},
    {"customer_id": "cust_2", "input_tokens": 3000000, "output_tokens": 1500000, "adjustment_usd": -7.5}
  ]
}
```

`adjustments` shows up to 50 customers (sorted by adjustment amount). Negative = credit (price decreased).

**Error:** `422` if `model_id` uses volume or graduated pricing.

---

### `POST /rerate/apply`

Apply the pricing adjustment. Atomically updates all affected customer costs and budget balances.

**Request body:** Same as `/rerate/preview`

**Response:** `200 OK`
```json
{
  "model_id": "gpt-4o",
  "customers_adjusted": 847,
  "total_adjustment_usd": -4231.50,
  "status": "applied"
}
```

**Side effects:**
- Each customer's `cost_usd` adjusted
- Per-model `cost_usd` adjusted
- `global:total_cost_usd` adjusted
- If customer has budget: balance credited back on price decrease

---

## Budget Alerts (Kafka + Webhook)

FluxMeter emits alerts to the `budget-alerts` Kafka topic when a window closes and budget crosses thresholds. If `POST /budget/{id}/webhook` is configured, the `webhook-worker` also POSTs to your HTTPS URL (optional HMAC via `X-FluxMeter-Signature`).

### Alert schema

```json
{
  "type": "BUDGET_EXHAUSTED",
  "customerId": "cust_42",
  "remainingBalanceUsd": 0.0,
  "windowCostUsd": 0.96,
  "modelId": "o3-mini",
  "windowStart": 1718534460000,
  "windowEnd": 1718534470000,
  "timestamp": 1718534472000
}
```

When spend exceeds balance, `remainingBalanceUsd` is `0` and excess is recorded in `budget:{customerId}:debt_usd`.

### Alert types

| Type | Meaning | Action |
|------|---------|--------|
| `BUDGET_LOW` | Balance crossed alert threshold | Warn customer, prepare to deny |
| `BUDGET_EXHAUSTED` | Balance <= 0 | Block all new requests for this customer |

### Consumer example

```python
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "my-app-budget-handler",
    "auto.offset.reset": "latest",
})
consumer.subscribe(["budget-alerts"])

while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    alert = json.loads(msg.value())
    if alert["type"] == "BUDGET_EXHAUSTED":
        block_customer(alert["customerId"])
    elif alert["type"] == "BUDGET_LOW":
        warn_customer(alert["customerId"], alert["remainingBalanceUsd"])
```

---

## Intelligence

Rule-based analysis over Redis usage/cost rollups — spend-delta decomposition, unit economics, catalog-priced simulation, linear forecast vs `initial_balance_usd` (per-customer or `POST /budget/global`), and threshold/rule-based webhook signals. These endpoints do not enforce budgets and do not guarantee zero overspend. Full guide with curl examples: **[intelligence-api.md](intelligence-api.md)**.

---

## Error Responses

All error responses follow this format:

```json
{"detail": "Error description"}
```

| Status | Meaning |
|--------|---------|
| 400 | Invalid input (negative amount, batch too large) |
| 401 | Invalid or missing API key |
| 403 | Customer API key not authorized for this `customerId` |
| 404 | Resource not found (customer, budget, span) |
| 409 | Idempotency conflict (same `eventId`, different payload) |
| 500 | Internal error (e.g. Redis unavailable on a path that requires it) |
| 503 | Retryable custody failure (`kafka_unavailable` / `event_pending`) |

---

## Rate Limits

The API itself has no built-in rate limiting. The `/budget/{id}/check` endpoint implements per-customer rate limiting (configurable via `max_rpm`). The API server itself should be protected by your infrastructure (API gateway, load balancer rate limits).

---

## SDK Reference

### Python SDK

```bash
pip install "fluxmeter>=2.0.2"
# DeliveryError requires >=2.0.2; do not use PyPI 1.5.0 for that import.
```

```python
from fluxmeter import DeliveryError, FluxMeter

meter = FluxMeter(
    api_url="http://localhost:8000",
    api_key="fm_live_...",
    environment="production",
)
```

| Method | Description |
|--------|-------------|
| `meter.track(customer_id, model_id, **kwargs)` | Track any LLM call |
| `meter.track_openai(customer_id, response)` | Auto-extract from OpenAI response |
| `meter.track_anthropic(customer_id, response)` | Auto-extract from Anthropic response |
| `meter.track_deepseek(customer_id, response)` | Auto-extract from DeepSeek response |
| `meter.track_qwen(customer_id, response)` | Auto-extract from Qwen/DashScope response |
| `meter.track_glm(customer_id, response)` | Auto-extract from Zhipu GLM response |
| `meter.track_moonshot(customer_id, response)` | Auto-extract from Moonshot/Kimi response |
| `meter.track_doubao(customer_id, response)` | Auto-extract from Doubao/Ark response |
| `meter.track_baichuan(customer_id, response)` | Auto-extract from Baichuan response |
| `meter.track_minimax(customer_id, response)` | Auto-extract from MiniMax response |
| `meter.track_hunyuan(customer_id, response)` | Auto-extract from Hunyuan response |
| `meter.wrap_stream(stream, customer_id, model_id)` | Streaming response wrapper |
| `meter.flush()` | Flush pending events (auto on exit) |

### `track()` parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `customer_id` | str | Yes | Customer identifier |
| `model_id` | str | Yes | Model name (e.g. "gpt-4o") |
| `provider` | str | No | Provider slug: `openai`, `anthropic`, `google`, `deepseek`, `qwen`, `zhipu`, `moonshot`, `doubao`, `baichuan`, `minimax`, `hunyuan` (default: `openai`) |
| `input_tokens` | int | No | Prompt/input tokens |
| `output_tokens` | int | No | Completion/output tokens |
| `cache_read_tokens` | int | No | Cached prompt tokens |
| `cache_write_tokens` | int | No | Cache write tokens |
| `reasoning_tokens` | int | No | Reasoning tokens (o1/o3) |
| `embedding_tokens` | int | No | Embedding tokens |
| `request_id` | str | No | Provider request ID |
| `span_id` | str | No | Observability span ID |
| `parent_span_id` | str | No | Agent run root — query cost via `GET /usage/span/{id}` |
| `session_id` | str | No | Conversation/project — query via `GET /usage/session/{id}` |
| `latency_ms` | int | No | Provider response time |
| `environment` | str | No | "production", "staging" |
| `metadata` | dict | No | Arbitrary key-value pairs |
