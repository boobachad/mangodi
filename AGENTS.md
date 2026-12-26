# AGENTS.md

Engineering rules for working in this repository. See `ARCHITECTURE.md` for topology, schema, and trade-offs.

## Stack & Commands

Go `1.27.4`, `chi/v5`, Huma v2, `pgx/v5`, PostgreSQL 16, Redis 7, River `v0.51.3`, `github.com/google/uuid`. AWS EC2 + CloudFront, Amazon Bedrock -> Groq.

```bash
just up           # start local Postgres 16 + Redis 7 on 127.0.0.1
just check        # golangci-lint (0 issues) + go vet
just test-int     # go test -race -count=1 -p=1 -timeout=5m ./...
just test-leaks   # goleak + goroutineleak + active_sse_streams == 0
just test-eval    # 20/20 grounded AI support eval
just build-arm64  # static linux/arm64 binary at bin/tomato-api-arm64
```

## Core Rules

### PostgreSQL, Locking & River
- Use `FOR NO KEY UPDATE` on `orders` and `riders` (never `FOR UPDATE`).
- Lock rows in global order `orders -> riders -> dispatch_offers` (sorted `ORDER BY id ASC`) across Accept, Cancel, and `OfferTimeoutWorker`.
- Compare `expires_at` against `clock_timestamp()` (never `NOW()`). Schedule `OfferTimeoutArgs` at `expires_at + 250ms`; if fired early while `PENDING`, roll back and return `river.JobSnooze(remaining + 100ms)` without calling `JobCompleteTx`.
- Pass `pgx.Tx` explicitly (never via `context.Context`). Wrap contention-prone transactions with `db.WithTxRetry` (`40P01`/`55P03`); never commit an aborted tx (`25P02`).
- Keep `apiPool (MaxConns=12)` for HTTP/`InsertTx` and `riverPool (MaxConns=8, MaxWorkers=4)` for River workers. Start River with `context.Background()` so `SIGTERM` cancels SSE before `riverClient.Stop`.

### Domain, HTTP, SSE & Redis
- Keep domain state out of Go memory: no `sync.Mutex` dispatch locks, local rate-limit maps, local SSE registries, or `time.Ticker` cron loops (use River `PeriodicJob`).
- Enforce `rider_id IS NOT NULL` on `READY -> PICKED_UP` across all roles (`409` if unassigned). Expire `PENDING` offers on `* -> CANCELLED` even when `rider_id IS NULL`. Initialize JSON slices non-nil (`[]`, never `null`).
- Scale money as `x100` integers (`total_scaled BIGINT`); serialize `total` as a JSON number.
- On `POST /api/payments/webhook`, bind `RawBody []byte` + `X-Signature` only; verify HMAC (`hmac.Equal`) and `|now - t| <= 300s` (`401`) before `json.Unmarshal`. Map SQLSTATE `23503` to `404`.
- Override `huma.NewError` / `huma.NewErrorWithContext` before route registration (redact 500s) and wire `chi` 404/405 to `{"error":{"code","message","details"}}`. Set `Cache-Control: no-store` on JSON responses.
- Keep `http.Server.WriteTimeout = 0` (`15s` route timeout on non-SSE routes only). Flush SSE `snapshot` immediately, emit `15s` `: ping`, publish post-commit with detached `2s` ctx. Drain on `SIGTERM`: cancel `shutdownCtx` -> `httpServer.Shutdown(10s)` (with `Close()` fallback) -> `riverClient.Stop(10s)` -> close DB/Redis.
- Use `redis.call('TIME')` for `riders:seen` and ZSET rate limiting (`ZADD` before `EXPIRE`). Hoist `PruneStaleRiders` (`LIMIT 0 500`) once per dispatch job.

### AI Support (`internal/support/`)
- Run IDOR (`403`), missing order (`404`), UUID extraction, `ClassifyDelayReason`, and `VerifyAnswer` in Go.
- Bedrock (`llm_bedrock.go`, primary): IAM role only, `Temperature = 0.00001` (never `0.0`), `WithRetryMaxAttempts(1)`, `8s` timeout.
- Groq (`llm_openai.go`, secondary): `openai/gpt-oss-20b`, `include_reasoning: false` (never `reasoning_format`), Turn 1 `required` -> Turn 2 `none`.
- Circuit breaker trips after 3 consecutive availability failures; HTTP `429` and Bedrock `ThrottlingException` do not trip it. Always fall back to deterministic renderer (0% 5xx).

### Go Style & Testing
- Use Go 1.27 idioms (`errors.AsType[T]`, `t.Context()`, `wg.Go`, `strings.CutPrefix`). Keep `github.com/google/uuid`. Never add `//nolint` or weaken linters.
- Never mock PostgreSQL or Redis. Never use `time.Sleep` in tests (`testing/synctest` for in-memory unit tests; backdated timestamps, channel barriers, and `require.Eventually` for real DB/Redis tests).
- Never compute expected test values by calling SUT functions; hardcode golden expectations and assert persisted DB/Redis rows.
