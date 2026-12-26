package eval

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const (
	defaultRiderCapacity = 2
	maxSeedActors        = 500
	maxRiderCapacity     = 100
	maxRestaurantJitterM = 280.0
	maxRiderJitterM      = 1400.0
	metersPerDegreeLat   = 111320.0
	goldenAngleRad       = 2.399963229728653
	seedTokenTTL         = 24 * time.Hour
	rollbackTimeout      = 5 * time.Second
	redisSeedTimeout     = 5 * time.Second

	luaSeedRiderLocation = `
local t = redis.call('TIME')
local srv_now = tonumber(t[1])
redis.call('GEOADD', KEYS[1], ARGV[1], ARGV[2], ARGV[3])
redis.call('ZADD', KEYS[2], srv_now, ARGV[3])
return srv_now
`
)

type Handler struct {
	pool       *pgxpool.Pool
	redis      *redis.Client
	auth       *auth.Service
	metrics    *telemetry.Metrics
	logger     *slog.Logger
	seedScript *redis.Script
}

func NewHandler(
	pool *pgxpool.Pool,
	redisClient *redis.Client,
	authSvc *auth.Service,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		pool:       pool,
		redis:      redisClient,
		auth:       authSvc,
		metrics:    metrics,
		logger:     logger,
		seedScript: redis.NewScript(luaSeedRiderLocation),
	}
}

type SeedActorsRequest struct {
	Riders        int           `json:"riders" minimum:"0" maximum:"500"`
	Restaurants   int           `json:"restaurants" minimum:"0" maximum:"500"`
	Customers     int           `json:"customers" minimum:"0" maximum:"500"`
	Near          domain.Coords `json:"near"`
	RiderCapacity int           `json:"rider_capacity,omitempty" minimum:"0" maximum:"100"`
}

type SeedActorsInput struct {
	Body SeedActorsRequest
}

type SeededRider struct {
	ID       uuid.UUID `json:"id"`
	Token    string    `json:"token"`
	Capacity int       `json:"capacity"`
}

type SeededActor struct {
	ID    uuid.UUID `json:"id"`
	Token string    `json:"token"`
}

type SeedActorsOutput struct {
	Body struct {
		Riders      []SeededRider `json:"riders"`
		Restaurants []SeededActor `json:"restaurants"`
		Customers   []SeededActor `json:"customers"`
	}
}

type MetricsOutput struct {
	Body telemetry.MetricsSnapshot
}

type seededRiderCoord struct {
	id  uuid.UUID
	lat float64
	lng float64
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:   "eval-seed-actors",
		Method:        http.MethodPost,
		Path:          "/api/eval/actors",
		DefaultStatus: http.StatusCreated,
		Summary:       "Seed riders, restaurants, and customers for evaluation",
		Tags:          []string{"Eval"},
	}, h.handleSeedActors)

	huma.Register(api, huma.Operation{
		OperationID: "eval-metrics",
		Method:      http.MethodGet,
		Path:        "/api/eval/metrics",
		Summary:     "Return per-instance invariant telemetry counters",
		Tags:        []string{"Eval"},
	}, h.handleMetrics)
}

func (h *Handler) handleSeedActors(ctx context.Context, input *SeedActorsInput) (*SeedActorsOutput, error) {
	req := input.Body
	if err := validateSeedActorsRequest(req); err != nil {
		return nil, err
	}

	if req.Riders > 0 {
		if err := h.preflightRedis(ctx); err != nil {
			return nil, httpapi.ToHumaError(ctx, h.logger, err)
		}
	}

	capacity := req.RiderCapacity
	if capacity == 0 {
		capacity = defaultRiderCapacity
	}

	out := &SeedActorsOutput{}
	out.Body.Riders = make([]SeededRider, 0, req.Riders)
	out.Body.Restaurants = make([]SeededActor, 0, req.Restaurants)
	out.Body.Customers = make([]SeededActor, 0, req.Customers)

	riderCoords := make([]seededRiderCoord, 0, req.Riders)

	if err := h.persistActorsTx(ctx, req.Near, capacity, req.Restaurants, req.Riders, req.Customers, out, &riderCoords); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	if err := h.seedRidersRedis(ctx, riderCoords); err != nil {
		h.compensateSeededActors(ctx, out)
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	return out, nil
}

func validateSeedActorsRequest(req SeedActorsRequest) error {
	if !domain.ValidCoords(req.Near.Lat, req.Near.Lng) {
		return httpapi.NewAPIError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "near coordinates out of valid range")
	}
	if !inRange(req.Riders, 0, maxSeedActors) ||
		!inRange(req.Restaurants, 0, maxSeedActors) ||
		!inRange(req.Customers, 0, maxSeedActors) {
		return httpapi.NewAPIError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "actor counts must be between 0 and 500")
	}
	if !inRange(req.RiderCapacity, 0, maxRiderCapacity) {
		return httpapi.NewAPIError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "rider_capacity must be between 0 and 100")
	}
	return nil
}

func inRange(v, lo, hi int) bool {
	return v >= lo && v <= hi
}

func (h *Handler) handleMetrics(_ context.Context, _ *struct{}) (*MetricsOutput, error) {
	return &MetricsOutput{
		Body: h.metrics.Snapshot(),
	}, nil
}
