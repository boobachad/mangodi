# Architecture

Tomato Backend is a single Go 1.27 deployable with modular internal packages. It runs behind Amazon CloudFront on EC2, using PostgreSQL 16 as the durable source of truth (including the River transactional job queue) and Redis 7 for ephemeral hot-path state (rider GEO, liveness, cooldowns, rate limits, and SSE Pub/Sub).

## System Overview

```mermaid
flowchart LR
    Clients --> CF["CloudFront"]
    CF --> API

    subgraph App["Go Binary (:8080)"]
        API["Order & Location API"]
        SSE["SSE Gateway"]
        Worker["River Dispatch Workers"]
    end

    CF --> SSE
    API --> PG[("PostgreSQL 16")]
    API --> RD[("Redis 7")]
    Worker -->|"queue & locks"| PG
    Worker -->|"GEO search"| RD
    SSE -->|"snapshot"| PG
    SSE -->|"pub/sub"| RD
    API --> Bedrock["Amazon Bedrock"]
    API -.->|"fallback"| Groq["Groq"]
```

## Order State Machine

```mermaid
stateDiagram-v2
    [*] --> PLACED : create order
    PLACED --> ACCEPTED : payment paid
    ACCEPTED --> READY : kitchen ready
    READY --> PICKED_UP : rider pickup
    PICKED_UP --> DELIVERED : delivered

    PLACED --> CANCELLED : cancel
    ACCEPTED --> CANCELLED : cancel (refund)
    READY --> CANCELLED : cancel (refund)

    DELIVERED --> [*]
    CANCELLED --> [*]
```

## Code Layout

- `cmd/server/`: Wires DB pools, migrations, River workers, Huma/Chi router, and graceful `SIGTERM` drain.
- `cmd/simulator/`: Deterministic `--seed` chaos runner (`main.go`, `client.go`, `workers.go`, `orders.go`, `sse.go`, `gate.go`) for 100-rider / 300-order load verification.
- `internal/domain/`: Pure types, exact `x100` integer money scaling, Haversine and batched ETA math, and narrow locator interfaces (no DB, Redis, or HTTP imports).
- `internal/db/`: Separate `apiPool` (12 conns) and `riverPool` (8 conns), embedded SQL migrations, and `WithTxRetry` for `40P01`/`55P03` lock contention.
- `internal/orders/` & `internal/payments/`: Order state machine, scoped idempotency keys, HMAC-before-parse payment webhooks, and `order_events`.
- `internal/locations/` & `internal/dispatch/`: Redis Lua GPS ingestion, hoisted stale-rider pruning, River dispatch/timeout workers, surge radius expansion, and 2-order route batching.
- `internal/tracking/`: Snapshot-first SSE stream handler (`handler.go`, `store.go`, `pubsub.go`), Redis Pub/Sub fan-out, 15s `: ping`, and terminal EOF handling.
- `internal/support/`: Pre-LLM IDOR check, deterministic 8-value `delay_reason`, 3-failure circuit breaker (`429` exempt), Bedrock -> Groq -> deterministic fallback, and `VerifyAnswer`.
- `internal/auth/`, `internal/ratelimit/`, `internal/httpapi/`, `internal/eval/`: HS256 JWT, Redis ZSET rate limiter, uniform error envelope, and `/api/eval/*` seeding/metrics hooks.
- `tests/integration/`: Real PostgreSQL and Redis concurrency, contract, ETA parity, and SSE leak tests.

## Data Model

### PostgreSQL 16 (9 Tables)

| Table | Primary Key | Notes |
| --- | --- | --- |
| `users` | `id` | `role` (`customer`, `restaurant`, `rider`, `admin`), `name`. |
| `restaurants` | `id` (FK `users`) | `lat`, `lng` bounds check, `avg_prep_seconds` (default 600). |
| `riders` | `id` (FK `users`) | `capacity >= 1`, `CHECK (active_orders >= 0 AND active_orders <= capacity)`. |
| `rider_routes` | `rider_id` (FK `riders`) | Ordered `stops` JSONB array for batched deliveries. |
| `orders` | `id` | Status, `payment_status`, `total_scaled BIGINT > 0`, `event_seq`, lifecycle timestamps, `promised_delivery_at`. Enforces paid-before-accept, rider-required on `PICKED_UP`/`DELIVERED`, and unassigned on `PLACED`/`ACCEPTED`. |
| `order_events` | `id` | Append-only audit log with `UNIQUE (order_id, order_seq)`. |
| `idempotency_keys` | `(actor_id, key)` | `request_hash`, `status_code`, `response_body`. |
| `payment_events` | `event_id` | `order_id`, `event_type`, `amount_scaled > 0`. |
| `dispatch_offers` | `id` | `order_id`, `rider_id`, `attempt`, `status`, `is_batched`, `expires_at > created_at`. |

Four partial unique indexes enforce concurrency invariants at the database layer:
- `uq_payment_events_one_applied_per_order` on `payment_events (order_id) WHERE event_type = 'payment.succeeded'`
- `uq_dispatch_offers_one_accepted` on `dispatch_offers (order_id) WHERE status = 'ACCEPTED'`
- `uq_dispatch_offers_one_pending` on `dispatch_offers (order_id) WHERE status = 'PENDING'`
- `uq_dispatch_offers_one_pending_per_rider` on `dispatch_offers (rider_id) WHERE status = 'PENDING'`

### Redis 7 Keyspace

| Key | Type | Purpose |
| --- | --- | --- |
| `riders:geo` | Geo Set | Live rider coordinates (`GEOADD` / `GEOSEARCH` with `WithCoord`, `Count: 1000`). |
| `riders:seen` | Sorted Set | Server-clock UNIX timestamps of last ping; pruned in 500-item Lua batches when `> 60s` old. |
| `riders:client_ts` | Hash | Monotonic client timestamp per rider to drop out-of-order delayed GPS pings. |
| `riders:cooldown:<id>` | String (TTL) | Short cooldown after offer expiry, offline accept, or batch revalidation failure. |
| `order:track:<id>` | Pub/Sub | Live `state_event` and `location_tick` updates published post-commit. |
| `rl:<actor_id>:<group>` | Sorted Set (TTL) | Atomic Lua sliding-window rate-limit buckets using Redis `TIME`. |

## Key Trade-Offs

**Preventing double assignment without distributed locks.**
Redis locks can expire mid-transaction and cannot commit atomically with order state. Instead, double assignment and over-capacity are blocked in PostgreSQL by the partial unique indexes (`uq_dispatch_offers_one_accepted`, `uq_dispatch_offers_one_pending`, `uq_dispatch_offers_one_pending_per_rider`) and `CHECK (active_orders <= capacity)`. Every mutating path (Accept, Cancel, Timeout) acquires `FOR NO KEY UPDATE` locks in the same global order (`orders -> riders -> dispatch_offers`), with `db.WithTxRetry` handling transient `40P01`/`55P03` contention.

**Handling late accepts after the 30s timeout.**
Inside the accept transaction, offer expiry is compared against `clock_timestamp()` rather than transaction-start `NOW()`. If a rider's accept request stalls on a row lock past the deadline, `clock_timestamp() >= expires_at` rejects it with `409` while `OfferTimeoutWorker` marks the offer `EXPIRED`, applies a short Redis cooldown, and enqueues the next attempt. If `OfferTimeoutWorker` fires slightly early, it rolls back and returns `river.JobSnooze`.

**Scaling 5-second rider location writes.**
Location writes never touch PostgreSQL. Each ping runs a single atomic Redis Lua script (`GEOADD` + `ZADD riders:seen` + `HSET riders:client_ts` using Redis server `TIME`) followed by a single read-only partial-index lookup (`idx_orders_active_rider`) to fan out SSE `location_tick` frames only when the rider has an active order. On the read side, dispatch jobs hoist `PruneStaleRiders` (`LIMIT 0 500`) once per job and issue read-only `GEOSEARCH` lookups (`FindNearbyOnlineNoPrune`), avoiding write contention during high-concurrency dispatch bursts.

**In-process River queue and detached Redis Pub/Sub.**
Running River inside the API binary lets `READY` transitions enqueue dispatch jobs via `InsertTx` in the same PostgreSQL transaction, eliminating dual-write gaps and a separate broker. Live tracking updates publish to Redis Pub/Sub after `tx.Commit()` using a detached 2s context (`context.WithoutCancel`), keeping DB transactions short. Because every SSE stream starts with a fresh PostgreSQL snapshot, transient Pub/Sub drops self-heal on reconnect.

**Grounded AI support with deterministic safety net.**
Order state, ETA, and the 8-value `delay_reason` are computed in Go before calling any LLM. Requests try Amazon Bedrock (via EC2 IAM role) first, then Groq, under a shared 12s budget and a 3-failure circuit breaker (`429` rate limits do not trip it). Every model answer passes `VerifyAnswer` to catch status or ETA contradictions; if all providers fail or fail verification, a deterministic grounded renderer answers with `200 OK` (0% 5xx).
