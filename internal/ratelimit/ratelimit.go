package ratelimit

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
)

const (
	GroupAPI      = "api"
	GroupLocation = "location"
	GroupSupport  = "support"

	defaultAPIRPM      = 600
	defaultLocationRPM = 60
	defaultSupportRPM  = 30
	defaultWindow      = time.Minute
	redisOpTimeout     = 250 * time.Millisecond
)

var slidingWindowScript = redis.NewScript(`
local key = KEYS[1]
local window_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local member = ARGV[3]
local ttl_sec = math.ceil(window_ms / 1000)

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cutoff = now_ms - window_ms

redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)

if count < limit then
	redis.call('ZADD', key, now_ms, member)
	redis.call('EXPIRE', key, ttl_sec)
	local remaining = limit - count - 1
	local reset_sec = math.floor((now_ms + window_ms) / 1000)
	return {1, remaining, 0, reset_sec}
end

local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local retry_ms = window_ms
if oldest and #oldest >= 2 then
	retry_ms = tonumber(oldest[2]) + window_ms - now_ms
	if retry_ms < 1000 then
		retry_ms = 1000
	end
end
local retry_sec = math.ceil(retry_ms / 1000)
local reset_sec = math.floor((now_ms + retry_ms) / 1000)
return {0, 0, retry_sec, reset_sec}
`)

type Config struct {
	APIRPM      int
	LocationRPM int
	SupportRPM  int
	Window      time.Duration
}

type Result struct {
	Allowed           bool
	Limit             int
	Remaining         int
	RetryAfterSeconds int
	ResetUnixSeconds  int64
}

// Limiter enforces per-actor sliding-window limits via an atomic Redis ZSET script.
type Limiter struct {
	redis  *redis.Client
	cfg    Config
	logger *slog.Logger
}

func NewLimiter(rdb *redis.Client, cfg Config, logger *slog.Logger) *Limiter {
	if cfg.APIRPM <= 0 {
		cfg.APIRPM = defaultAPIRPM
	}
	if cfg.LocationRPM <= 0 {
		cfg.LocationRPM = defaultLocationRPM
	}
	if cfg.SupportRPM <= 0 {
		cfg.SupportRPM = defaultSupportRPM
	}
	if cfg.Window <= 0 {
		cfg.Window = defaultWindow
	}
	return &Limiter{
		redis:  rdb,
		cfg:    cfg,
		logger: logger,
	}
}

func Key(actorID, group string) string {
	return "rl:" + actorID + ":" + group
}

func (l *Limiter) Allow(ctx context.Context, actorID, group string, limit int) (Result, error) {
	if limit <= 0 {
		limit = l.cfg.APIRPM
	}
	opCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()

	key := Key(actorID, group)
	raw, err := slidingWindowScript.Run(
		opCtx,
		l.redis,
		[]string{key},
		l.cfg.Window.Milliseconds(),
		limit,
		uuid.NewString(),
	).Int64Slice()
	if err != nil {
		return Result{}, fmt.Errorf("run rate-limit script: %w", err)
	}
	if len(raw) < 4 {
		return Result{}, fmt.Errorf("unexpected rate-limit script reply length %d", len(raw))
	}

	return Result{
		Allowed:           raw[0] == 1,
		Limit:             limit,
		Remaining:         int(raw[1]),
		RetryAfterSeconds: int(raw[2]),
		ResetUnixSeconds:  raw[3],
	}, nil
}

func Headers(res Result) http.Header {
	hdr := make(http.Header)
	hdr.Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
	hdr.Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
	hdr.Set("X-RateLimit-Reset", strconv.FormatInt(res.ResetUnixSeconds, 10))
	if !res.Allowed {
		retryAfter := max(res.RetryAfterSeconds, 1)
		hdr.Set("Retry-After", strconv.Itoa(retryAfter))
	}
	return hdr
}

func ErrorWithHeaders(res Result) error {
	apiErr := httpapi.NewAPIError(http.StatusTooManyRequests, domain.ErrCodeRateLimited, "rate limit exceeded")
	return huma.ErrorWithHeaders(apiErr, Headers(res))
}

// HumaMiddleware enforces per-actor sliding-window rate limits on authenticated non-exempt routes.
// Unauthenticated requests pass through to route-level auth; Redis errors fail open.
func (l *Limiter) HumaMiddleware(api huma.API, authSvc *auth.Service) func(hctx huma.Context, next func(huma.Context)) {
	mw := &humaRateLimitMiddleware{limiter: l, api: api, authSvc: authSvc}
	return mw.Handle
}

type humaRateLimitMiddleware struct {
	limiter *Limiter
	api     huma.API
	authSvc *auth.Service
}

func (m *humaRateLimitMiddleware) Handle(hctx huma.Context, next func(huma.Context)) {
	path := hctx.URL().Path
	if isExemptPath(path) {
		next(hctx)
		return
	}

	claims, ok := extractClaims(hctx, m.authSvc)
	if !ok {
		next(hctx)
		return
	}

	hctx = huma.WithContext(hctx, auth.WithClaims(hctx.Context(), claims))
	reqCtx := hctx.Context()
	group, limit := m.limiter.classifyRoute(path)
	res, err := m.limiter.Allow(reqCtx, claims.ActorID.String(), group, limit)
	if err != nil {
		if m.limiter.logger != nil {
			m.limiter.logger.WarnContext(reqCtx, "rate limiter failed open", slog.String("error", err.Error()))
		}
		next(hctx)
		return
	}

	applyHeaders(hctx, Headers(res))
	if !res.Allowed {
		_ = huma.WriteErr(m.api, hctx, http.StatusTooManyRequests, "rate limit exceeded",
			httpapi.NewAPIError(http.StatusTooManyRequests, domain.ErrCodeRateLimited, "rate limit exceeded"))
		return
	}

	next(hctx)
}

func (l *Limiter) classifyRoute(path string) (string, int) {
	if strings.HasPrefix(path, "/api/riders/") && strings.HasSuffix(path, "/location") {
		return GroupLocation, l.cfg.LocationRPM
	}
	if path == "/api/support/ask" {
		return GroupSupport, l.cfg.SupportRPM
	}
	return GroupAPI, l.cfg.APIRPM
}

func isExemptPath(path string) bool {
	switch path {
	case "/", "/healthz", "/readyz", "/docs", "/openapi.yaml", "/openapi.json",
		"/api/eval/actors", "/api/eval/metrics", "/api/payments/webhook":
		return true
	default:
		return false
	}
}

func extractClaims(ctx huma.Context, authSvc *auth.Service) (auth.Claims, bool) {
	if authSvc == nil {
		return auth.Claims{}, false
	}
	token := parseBearerToken(ctx.Header("Authorization"))
	if token == "" && strings.HasSuffix(ctx.URL().Path, "/track") {
		token = strings.TrimSpace(ctx.Query("token"))
	}
	if token == "" {
		return auth.Claims{}, false
	}
	claims, err := authSvc.VerifyToken(token)
	if err != nil {
		return auth.Claims{}, false
	}
	return claims, true
}

func parseBearerToken(header string) string {
	fields := strings.Fields(header)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return ""
	}
	return fields[1]
}

func applyHeaders(ctx huma.Context, hdr http.Header) {
	for k, vals := range hdr {
		for _, v := range vals {
			ctx.SetHeader(k, v)
		}
	}
}
