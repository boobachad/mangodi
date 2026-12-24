package locations

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	ingestLocationLua = `
local t = redis.call('TIME')
local srv_now = tonumber(t[1])
local rider_id = ARGV[1]
local lng = ARGV[2]
local lat = ARGV[3]
local has_ts = tonumber(ARGV[4])
local client_ts = tonumber(ARGV[5])

if has_ts == 1 then
  local prev = redis.call('HGET', KEYS[3], rider_id)
  if prev and client_ts < tonumber(prev) then
    return 0
  end
  redis.call('HSET', KEYS[3], rider_id, client_ts)
end

redis.call('GEOADD', KEYS[1], lng, lat, rider_id)
redis.call('ZADD', KEYS[2], srv_now, rider_id)
return 1
`

	pruneStaleRidersChunkLua = `
local t = redis.call('TIME')
local srv_now = tonumber(t[1])
local cutoff = srv_now - tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local stale = redis.call('ZRANGE', KEYS[1], '-inf', '(' .. cutoff, 'BYSCORE', 'LIMIT', 0, limit)
if #stale == 0 then
  return 0
end
redis.call('ZREM', KEYS[1], unpack(stale))
redis.call('ZREM', KEYS[2], unpack(stale))
redis.call('HDEL', KEYS[3], unpack(stale))
return #stale
`

	isRiderOnlineLua = `
local t = redis.call('TIME')
local srv_now = tonumber(t[1])
local cutoff = srv_now - tonumber(ARGV[2])
local seen = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not seen or tonumber(seen) < cutoff then
  return 0
end
return 1
`

	getFreshRiderLocationLua = `
local t = redis.call('TIME')
local srv_now = tonumber(t[1])
local cutoff = srv_now - tonumber(ARGV[2])
local seen = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not seen or tonumber(seen) < cutoff then
  return {}
end
local pos = redis.call('GEOPOS', KEYS[2], ARGV[1])
if not pos or not pos[1] or pos[1] == false then
  return {}
end
return {pos[1][1], pos[1][2]}
`
)

type Service struct {
	pool           *pgxpool.Pool
	redis          *redis.Client
	publisher      domain.EventPublisher
	logger         *slog.Logger
	ingestScript   *redis.Script
	pruneScript    *redis.Script
	onlineScript   *redis.Script
	freshLocScript *redis.Script
}

func NewService(
	pool *pgxpool.Pool,
	redisClient *redis.Client,
	publisher domain.EventPublisher,
	logger *slog.Logger,
) *Service {
	return &Service{
		pool:           pool,
		redis:          redisClient,
		publisher:      publisher,
		logger:         logger,
		ingestScript:   redis.NewScript(ingestLocationLua),
		pruneScript:    redis.NewScript(pruneStaleRidersChunkLua),
		onlineScript:   redis.NewScript(isRiderOnlineLua),
		freshLocScript: redis.NewScript(getFreshRiderLocationLua),
	}
}

func (s *Service) IngestLocation(
	ctx context.Context,
	riderID uuid.UUID,
	coords domain.Coords,
	hasClientTS bool,
	clientTSMillis int64,
) (bool, error) {
	if !domain.ValidCoords(coords.Lat, coords.Lng) {
		return false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "valid lat and lng are required")
	}
	hasTSFlag := 0
	if hasClientTS {
		hasTSFlag = 1
	}

	keys := []string{
		domain.RedisKeyRidersGeo,
		domain.RedisKeyRidersSeen,
		domain.RedisKeyRidersClientTS,
	}
	res, err := s.ingestScript.Run(ctx, s.redis, keys,
		riderID.String(),
		coords.Lng,
		coords.Lat,
		hasTSFlag,
		clientTSMillis,
	).Int()
	if err != nil {
		return false, domain.WrapAppError(http.StatusServiceUnavailable, domain.ErrCodeServiceUnavailable, "location store unavailable", err)
	}
	if res == 0 {
		return false, nil
	}

	if s.publisher != nil && s.pool != nil {
		s.publishActiveOrderTicks(ctx, riderID, coords)
	}
	return true, nil
}

type activeRiderOrder struct {
	orderID    uuid.UUID
	status     domain.OrderStatus
	dropoff    domain.Coords
	restCoords domain.Coords
}

func (s *Service) publishActiveOrderTicks(ctx context.Context, riderID uuid.UUID, riderLoc domain.Coords) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.id, o.status, o.dropoff_lat, o.dropoff_lng, r.lat, r.lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.rider_id = $1 AND o.status IN ('READY', 'PICKED_UP')
	`, riderID)
	if err != nil {
		if s.logger != nil {
			s.logger.WarnContext(ctx, "query active rider orders failed",
				slog.String("rider_id", riderID.String()),
				slog.String("error", err.Error()),
			)
		}
		return
	}
	defer rows.Close()

	active := make([]activeRiderOrder, 0, 2)
	for rows.Next() {
		var rec activeRiderOrder
		var statusStr string
		if scanErr := rows.Scan(
			&rec.orderID, &statusStr,
			&rec.dropoff.Lat, &rec.dropoff.Lng,
			&rec.restCoords.Lat, &rec.restCoords.Lng,
		); scanErr != nil {
			continue
		}
		rec.status = domain.OrderStatus(statusStr)
		active = append(active, rec)
	}
	if rowsErr := rows.Err(); rowsErr != nil && s.logger != nil {
		s.logger.WarnContext(ctx, "iterate active rider orders failed", slog.String("error", rowsErr.Error()))
	}
	rows.Close()
	if len(active) == 0 {
		return
	}

	now := time.Now().UTC()
	for _, rec := range active {
		locCopy := riderLoc
		eta := domain.CalculateETA(domain.ETAInput{
			Status:               rec.status,
			HasRider:             true,
			RemainingPrepSeconds: 0,
			Restaurant:           rec.restCoords,
			Dropoff:              rec.dropoff,
			Rider:                &locCopy,
		})
		ev := domain.TrackEvent{
			Kind:          domain.TrackEventKindLocationTick,
			OrderSeq:      0,
			OrderID:       rec.orderID,
			Status:        rec.status,
			RiderLocation: &locCopy,
			ETASeconds:    eta,
			EventType:     "LOCATION_TICK",
			OccurredAt:    now,
		}
		if pubErr := s.publisher.PublishTrackEvent(ctx, ev); pubErr != nil && s.logger != nil {
			s.logger.WarnContext(ctx, "publish location_tick failed",
				slog.String("order_id", rec.orderID.String()),
				slog.String("error", pubErr.Error()),
			)
		}
	}
}
