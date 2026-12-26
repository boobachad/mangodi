set shell := ["bash", "-euo", "pipefail", "-c"]
set dotenv-load := true
set positional-arguments := true

env_flag := if path_exists(".env") == "true" { "--env-file .env" } else { "" }
compose := "docker compose " + env_flag + " -f deploy/docker-compose.yml"

# List all available recipes
default:
    @just --list

# Start local persistent PostgreSQL 16 and Redis 7 (loopback 127.0.0.1)
[group('dev')]
up:
    #!/usr/bin/env bash
    set -euo pipefail
    pg_user="${POSTGRES_USER:-tomato}"
    pg_pass="${POSTGRES_PASSWORD:-tomato_dev_password}"
    pg_db="${POSTGRES_DB:-tomato}"
    pg_url="postgres://${pg_user}:${pg_pass}@127.0.0.1:5432/${pg_db}?sslmode=disable"
    pg_listening=0
    pg_ready=0
    if command -v pg_isready >/dev/null 2>&1 && pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1; then
        pg_listening=1
    fi
    if command -v psql >/dev/null 2>&1 && PGCONNECT_TIMEOUT=2 psql "$pg_url" -w -Atqc 'SELECT 1' </dev/null >/dev/null 2>&1; then
        pg_ready=1
    fi
    if [ "$pg_ready" = "1" ] && redis-cli -h 127.0.0.1 -p 6379 ping 2>/dev/null | grep -q PONG; then
        echo "Local Postgres & Redis already healthy on 127.0.0.1."
        exit 0
    fi
    if [ "$pg_listening" = "1" ] && command -v psql >/dev/null 2>&1 && [ "$pg_ready" = "0" ]; then
        echo "[FAIL] 127.0.0.1:5432 is already occupied by a Postgres server without accessible role/db '${pg_user}/${pg_db}'." >&2
        echo "Stop the conflicting service or run tests with explicit DATABASE_URL/REDIS_URL on alternate ports." >&2
        exit 1
    fi
    {{compose}} up -d postgres redis
    echo "Waiting for postgres & redis health..."
    for i in $(seq 1 30); do
        pg_ok=$({{compose}} exec -T postgres pg_isready -U "$pg_user" -d "$pg_db" >/dev/null 2>&1 && echo 1 || echo 0)
        rd_ok=$({{compose}} exec -T redis redis-cli ping 2>/dev/null | grep -q PONG && echo 1 || echo 0)
        if [ "$pg_ok" = "1" ] && [ "$rd_ok" = "1" ]; then echo "Infra healthy."; exit 0; fi
        sleep 1
    done
    echo "Timed out waiting for infra"; exit 1

# Stop local containers (NEVER deletes persistent volumes)
[group('dev')]
down:
    {{compose}} stop

# Truncate application tables + river_job & flush local test Redis safely
[group('dev')]
reset-db:
    {{compose}} exec -T postgres psql -U "${POSTGRES_USER:-tomato}" -d "${POSTGRES_DB:-tomato}" -c "TRUNCATE dispatch_offers, order_events, payment_events, idempotency_keys, orders, riders, restaurants, users RESTART IDENTITY CASCADE; DO \$\$ BEGIN IF to_regclass('public.river_job') IS NOT NULL THEN TRUNCATE river_job RESTART IDENTITY CASCADE; END IF; END \$\$;"
    {{compose}} exec -T redis redis-cli FLUSHDB

# Run API server locally (defaults to LLM_CHAIN=deterministic if unset)
[group('dev')]
run:
    go run ./cmd/server

# Format code with gofmt
[group('quality')]
fmt:
    gofmt -s -w .

# Run golangci-lint (Go 1.27 v2 config)
[group('quality')]
lint:
    golangci-lint run ./...

# Run linter and go vet
[group('quality')]
check: lint
    go vet ./...

# Run Go vulnerability check
[group('quality')]
vuln:
    govulncheck ./...

# Fast unit & in-memory synctest suite (no DB required)
[group('test')]
test-unit:
    go test -race -short -count=1 ./...

# Full real-Postgres + real-Redis integration & concurrency race suite
[group('test')]
test-int: up
    go test -race -count=1 -p=1 -timeout=5m ./...

# Go 1.27 GA goroutineleak + goleak + active_sse_streams leak check
[group('test')]
test-leaks: up
    go test -race -count=1 -timeout=5m -run 'Leak|SSE|Shutdown' ./internal/tracking/... ./tests/integration/...

# 20-case grounded AI support eval scorecard
[group('test')]
test-eval:
    go test -race -v -count=1 -run TestSupportEval ./internal/support/...

# Run 100-rider / 300-order chaos simulator against BASE_URL
[group('test')]
sim BASE_URL="http://localhost:8080":
    @url="{{BASE_URL}}"; url="${url#BASE_URL=}"; go run ./cmd/simulator --base-url "$url"

# Build static ARM64 binary off-box (preserves EC2 t4g.small CPU credits)
[group('ops')]
build-arm64:
    mkdir -p bin
    CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o bin/tomato-api-arm64 ./cmd/server

# Deploy on EC2 behind CloudFront (host :8080)
[group('ops')]
deploy:
    {{compose}} up -d --build
    docker builder prune -f

# Authenticated end-to-end HTTPS & unbuffered SSE smoke test (asserts /healthz, snapshot, and : ping)
[group('ops')]
smoke-sse BASE_URL:
    #!/usr/bin/env bash
    set -euo pipefail
    curl -fsS "{{BASE_URL}}/healthz" | jq -e '.status == "ok"' >/dev/null
    actors=$(curl -fsS -X POST "{{BASE_URL}}/api/eval/actors" \
      -H "Content-Type: application/json" \
      -d '{"riders":1,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}')
    cust_tok=$(echo "$actors" | jq -r '.customers[0].token')
    rest_id=$(echo "$actors" | jq -r '.restaurants[0].id')
    order_id=$(curl -fsS -X POST "{{BASE_URL}}/api/orders" \
      -H "Authorization: Bearer ${cust_tok}" \
      -H "Idempotency-Key: smoke-$(date +%s)-$$" \
      -H "Content-Type: application/json" \
      -d "{\"restaurant_id\":\"${rest_id}\",\"items\":[{\"name\":\"dosa\",\"qty\":1,\"price\":100}],\"total\":100,\"dropoff\":{\"lat\":12.98,\"lng\":77.60}}" \
      | jq -r '.id')
    echo "Streaming authenticated SSE for order ${order_id} (20s)..."
    out=$(curl -fsS -N --no-buffer --max-time 20 "{{BASE_URL}}/api/orders/${order_id}/track?token=${cust_tok}" || true)
    echo "$out" | head -n 20
    echo "$out" | grep -q 'data:' || { echo "[FAIL] Missing SSE snapshot/data frame"; exit 1; }
    echo "$out" | grep -q ': ping' || { echo "[FAIL] Missing 15s SSE heartbeat (: ping)"; exit 1; }
    echo "[OK] Authenticated HTTPS + unbuffered SSE verified."
