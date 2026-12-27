# Tomato Backend

Food-delivery backend written in Go 1.27 with PostgreSQL 16, Redis 7, River transactional queues, SSE live tracking, and a grounded AI support endpoint (Amazon Bedrock with Groq failover and deterministic fallback).

- **Live API:** `https://djfggc21aqzb4.cloudfront.net` (OpenAPI docs: [`/docs`](https://djfggc21aqzb4.cloudfront.net/docs), health: [`/healthz`](https://djfggc21aqzb4.cloudfront.net/healthz))

See [ARCHITECTURE.md](./ARCHITECTURE.md) for system diagrams, schema details, and design trade-offs.

## Setup

### Requirements
- Go 1.27+
- PostgreSQL 16 and Redis 7 (local or via Docker Compose)
- `just` (optional, wraps common dev, test, and deploy commands)

### Run Locally
```bash
cp .env.example .env
just up      # starts Postgres 16 + Redis 7 on 127.0.0.1
just run     # boots cmd/server on :8080 and applies SQL + River migrations
```

Interactive OpenAPI docs are served at `GET /docs`, liveness at `GET /healthz`, and readiness at `GET /readyz`.

### Deploy (AWS EC2 + CloudFront)
```bash
cp .env.example .env   # set JWT_SECRET, ORIGIN_VERIFY_SECRET, LLM_CHAIN=bedrock,groq, GROQ_API_KEY
just deploy            # builds and starts Postgres, Redis, and API on host :8080
```

## Configuration (`.env.example`)

| Variable | Default | Notes |
| --- | --- | --- |
| `APP_ENV` | `production` | Rejects the dev placeholder `JWT_SECRET` outside `development`/`test`. |
| `PORT` | `8080` | Plain HTTP port; TLS terminates at CloudFront. |
| `DATABASE_URL` | required | PostgreSQL 16 connection URI. |
| `REDIS_URL` | required | Redis 7 connection URI. |
| `JWT_SECRET` | required | HS256 signing key (`>= 32` bytes, must differ from `PAYMENT_WEBHOOK_SECRET`). |
| `PAYMENT_WEBHOOK_SECRET` | empty | HMAC-SHA256 secret for `POST /api/payments/webhook`. |
| `ENABLE_EVAL_HOOKS` | `false` | Enables `POST /api/eval/actors` and `GET /api/eval/metrics`. |
| `RATE_LIMIT_API_RPM` | `600` | Per-actor sliding-window rate limit (requests/min). |
| `ORIGIN_VERIFY_SECRET` | empty | Enforces `X-Origin-Verify` header when set behind CloudFront. |
| `LLM_CHAIN` | `deterministic` | Comma-separated failover order: `bedrock,groq` (falls back to deterministic renderer). |
| `AWS_REGION` | `ap-south-1` | Region for Amazon Bedrock Converse (uses EC2 IAM role). |
| `BEDROCK_MODEL_ID` | `apac.amazon.nova-lite-v1:0` | Primary Bedrock model. |
| `GROQ_API_KEY` | empty | API key for Groq secondary failover (`openai/gpt-oss-20b`). |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `tomato` | Used by `deploy/docker-compose.yml`. |

## Seeding Test Actors

With `ENABLE_EVAL_HOOKS=true`, seed test customers, restaurants, and online riders with signed JWTs:

```bash
curl -fsS -X POST "http://localhost:8080/api/eval/actors" \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": {"lat": 12.9716, "lng": 77.5946},
    "rider_capacity": 2
  }' | jq .
```

Pass the returned token as `Authorization: Bearer <token>` on API routes. Error responses use a uniform `{"error":{"code","message","details"}}` envelope.

## Live Tracking (SSE)

Customers and admins subscribe to `GET /api/orders/:id/track` using `Authorization: Bearer <token>` or `?token=<token>` for `EventSource` clients.

- On connect, the server flushes an `event: snapshot` frame loaded from PostgreSQL (`order_id`, `status`, `eta_seconds`, `rider_location`).
- Subsequent updates arrive over Redis Pub/Sub (`order:track:<id>`) as `event: state_event` (with monotonic `id: <order_seq>`) and `event: location_tick`.
- A `: ping` heartbeat is emitted every 15 seconds.
- Once an order reaches `DELIVERED` or `CANCELLED`, the final frame is flushed and the stream closes. Reconnecting with `Last-Event-ID` at or after the terminal sequence returns `204 No Content`.

## Feature Status

### Core

| Feature | Status | Notes |
| --- | --- | --- |
| Auth & roles | Done | HS256 JWT (`customer`, `restaurant`, `rider`, `admin`), Huma input validation, uniform error envelope, OpenAPI `/docs`. |
| Order state machine | Done | `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` plus cancel guards and `(actor_id, key)` idempotency (`422` on payload mismatch). |
| Rider locations | Done | Atomic Redis Lua `GEOADD` + server-clock `riders:seen` + monotonic `riders:client_ts`, chunked `> 60s` offline pruning. |
| Async dispatch | Done | Transactional River queue (`InsertTx`), four partial unique indexes, 30s offer expiry/snooze, cooldowns, foreign-rider `403`. |
| Live tracking & ETA | Done | Snapshot-first SSE (`/api/orders/:id/track`), Redis Pub/Sub ticks, 15s `: ping`, `Last-Event-ID` replay, terminal EOF. |
| Payment webhook | Done | HMAC-SHA256 + `+/-300s` replay check before JSON parse, idempotent `payment_events`, cancel race transitions paid orders to `REFUND_REQUIRED`. |
| AI support | Done | Pre-LLM IDOR check, 8-value `delay_reason`, Bedrock -> Groq -> deterministic failover, 3-failure circuit breaker, `VerifyAnswer`. |
| Concurrency tests & simulator | Done | Real Postgres + Redis race suite (`tests/integration/`) and deterministic `--seed` 100-rider / 300-order simulator (`cmd/simulator/`). |

### Beyond Core (Live)

- **2-order route batching:** Doubles effective fleet throughput during peak hours without adding riders. Greedy batching assigns a second nearby `READY` order onto an active rider's route (`rider_routes`) under `active_orders <= capacity` and pickup-distance guards, pushing updated route-collapse ETAs to both customers over SSE (`tests/integration/batch_eta_test.go`).
- **Surge-aware dispatch:** Keeps high-demand zones moving without letting quiet-zone orders starve indefinitely. Pending orders are prioritized by local supply/demand pressure with a time-based starvation boost, expanding search radius up to 25 km when nearby riders are saturated (`internal/dispatch/surge_test.go`).
- **Per-actor sliding-window rate limiting:** Prevents a single noisy client or runaway retry loop from starving shared Postgres/Redis pools. Uses an atomic Redis ZSET Lua limiter (`RATE_LIMIT_API_RPM=600`) keyed by verified JWT actor ID, returning `X-RateLimit-*` and `Retry-After` headers while exempting health, docs, webhooks, and eval hooks (`tests/integration/dispatch_race_test.go`, `internal/ratelimit/`).

## Commands

```bash
just check        # golangci-lint (0 issues) + go vet
just test-unit    # fast unit and synctest suite
just test-int     # full race suite against real Postgres + Redis
just test-leaks   # goleak + goroutineleak + active_sse_streams == 0
just test-eval    # 20-case grounded AI support eval
just sim          # run chaos simulator against localhost:8080
just build-arm64  # static linux/arm64 binary at bin/tomato-api-arm64
```

## AI Usage Log

- Used AI upfront to research the architecture and compare trade-offs (River in Postgres vs a separate broker, Redis GEO vs Uber H3 for rider proximity, SSE vs WebSockets).
- Used it during implementation for repetitive test fixtures, looking up Huma v2 / River / Bedrock SDK quirks, and drafting `AGENTS.md` and parts of the docs.
- Wired, debugged, and verified everything locally against Postgres/Redis with `go test -race` and the `cmd/simulator` load runs.
