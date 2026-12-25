package dispatch

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/domain"
)

type orderContext struct {
	orderID   uuid.UUID
	pickup    domain.Coords
	dropoff   domain.Coords
	readyAt   time.Time
	createdAt time.Time
}

type riderCapacityInfo struct {
	capacity     int
	activeOrders int
}

type activeOrderRoute struct {
	orderID uuid.UUID
	pickup  domain.Coords
	dropoff domain.Coords
}

type rankedCandidate struct {
	riderID   uuid.UUID
	isBatched bool
	demoted   bool
	triedAt   time.Time
	score     float64
}

func surgeRadiiKM() []float64 {
	return []float64{3, 6, 10, 25}
}

func findRankedCandidates(
	ctx context.Context,
	pool *pgxpool.Pool,
	rdb *redis.Client,
	locator domain.RiderLocator,
	ord orderContext,
	logger *slog.Logger,
) ([]rankedCandidate, error) {
	triedAtMap, err := loadTriedRiders(ctx, pool, ord.orderID)
	if err != nil {
		return nil, err
	}

	for _, radiusKM := range surgeRadiiKM() {
		nearby, err := findNearbyForDispatch(ctx, locator, ord.pickup.Lat, ord.pickup.Lng, radiusKM)
		if err != nil {
			return nil, fmt.Errorf("find nearby riders (%.0fkm): %w", radiusKM, err)
		}
		if len(nearby) == 0 {
			continue
		}

		candidates, err := scoreNearbyRiders(ctx, pool, rdb, locator, ord, nearby, triedAtMap, logger)
		if err != nil {
			return nil, err
		}
		if len(candidates) > 0 {
			return candidates, nil
		}
	}
	return nil, nil
}

func scoreNearbyRiders(
	ctx context.Context,
	pool *pgxpool.Pool,
	rdb *redis.Client,
	locator domain.RiderLocator,
	ord orderContext,
	nearby []domain.NearbyRider,
	triedAtMap map[uuid.UUID]time.Time,
	logger *slog.Logger,
) ([]rankedCandidate, error) {
	ids := make([]uuid.UUID, 0, len(nearby))
	for _, nr := range nearby {
		ids = append(ids, nr.RiderID)
	}

	capacities, err := loadRiderCapacities(ctx, pool, ids)
	if err != nil {
		return nil, err
	}
	activeRoutes, err := loadActiveOrderRoutes(ctx, pool, ids)
	if err != nil {
		return nil, err
	}
	cooldownSet := loadRedisCooldowns(ctx, rdb, ids, logger)

	ranked := make([]rankedCandidate, 0, len(nearby))
	for _, nr := range nearby {
		capInfo, ok := capacities[nr.RiderID]
		if !ok || capInfo.activeOrders >= capInfo.capacity {
			continue
		}

		cand, eligible := evaluateCandidate(ctx, locator, nr, capInfo, activeRoutes[nr.RiderID], ord)
		if !eligible {
			continue
		}

		triedAt, tried := triedAtMap[nr.RiderID]
		_, cooling := cooldownSet[nr.RiderID]
		cand.demoted = tried || cooling
		if tried {
			cand.triedAt = triedAt
		}
		ranked = append(ranked, cand)
	}

	slices.SortFunc(ranked, compareRankedCandidates)
	return ranked, nil
}

func evaluateCandidate(
	ctx context.Context,
	locator domain.RiderLocator,
	nr domain.NearbyRider,
	capInfo riderCapacityInfo,
	routes []activeOrderRoute,
	ord orderContext,
) (rankedCandidate, bool) {
	firstMile := float64(domain.TravelSeconds(nr.DistanceKM))
	if capInfo.activeOrders == 0 {
		return rankedCandidate{
			riderID:   nr.RiderID,
			isBatched: false,
			score:     firstMile,
		}, true
	}

	if capInfo.activeOrders != 1 || capInfo.capacity < 2 || len(routes) != 1 {
		return rankedCandidate{}, false
	}
	riderLoc := nr.Coords
	if riderLoc == nil {
		riderLoc = fetchOptionalRiderLoc(ctx, locator, nr.RiderID)
	}
	o1 := routes[0]
	plan, ok := domain.PlanTwoOrderBatch(riderLoc, o1.orderID, o1.pickup, o1.dropoff, ord.orderID, ord.pickup, ord.dropoff)
	if !ok {
		return rankedCandidate{}, false
	}
	return rankedCandidate{
		riderID:   nr.RiderID,
		isBatched: true,
		score:     firstMile + float64(plan.DetourO1Seconds+plan.DetourO2Seconds),
	}, true
}

func fetchOptionalRiderLoc(ctx context.Context, locator domain.RiderLocator, riderID uuid.UUID) *domain.Coords {
	if locator == nil {
		return nil
	}
	loc, err := locator.GetRiderLocation(ctx, riderID)
	if err != nil {
		return nil
	}
	return loc
}

func compareRankedCandidates(a, b rankedCandidate) int {
	if a.demoted != b.demoted {
		if !a.demoted {
			return -1
		}
		return 1
	}
	if a.demoted {
		if c := compareTriedAt(a.triedAt, b.triedAt); c != 0 {
			return c
		}
	}
	if c := cmp.Compare(a.score, b.score); c != 0 {
		return c
	}
	return cmp.Compare(a.riderID.String(), b.riderID.String())
}

func compareTriedAt(a, b time.Time) int {
	if a.IsZero() != b.IsZero() {
		if a.IsZero() {
			return -1
		}
		return 1
	}
	return a.Compare(b)
}

func loadTriedRiders(ctx context.Context, pool *pgxpool.Pool, orderID uuid.UUID) (map[uuid.UUID]time.Time, error) {
	rows, err := pool.Query(ctx, `
		SELECT rider_id, MAX(expires_at)
		FROM dispatch_offers
		WHERE order_id = $1 AND status IN ('EXPIRED', 'REJECTED')
		GROUP BY rider_id
	`, orderID)
	if err != nil {
		return nil, fmt.Errorf("query tried riders: %w", err)
	}
	defer rows.Close()

	tried := make(map[uuid.UUID]time.Time)
	for rows.Next() {
		var (
			id        uuid.UUID
			expiresAt time.Time
		)
		if err := rows.Scan(&id, &expiresAt); err != nil {
			return nil, fmt.Errorf("scan tried rider: %w", err)
		}
		tried[id] = expiresAt
	}
	return tried, rows.Err()
}

func loadRiderCapacities(ctx context.Context, pool *pgxpool.Pool, ids []uuid.UUID) (map[uuid.UUID]riderCapacityInfo, error) {
	rows, err := pool.Query(ctx, `
		SELECT r.id, r.capacity, r.active_orders
		FROM riders r
		WHERE r.id = ANY($1)
		  AND r.active_orders < r.capacity
		  AND NOT EXISTS (
		      SELECT 1 FROM dispatch_offers d
		      WHERE d.rider_id = r.id AND d.status = 'PENDING'
		  )
	`, ids)
	if err != nil {
		return nil, fmt.Errorf("query rider capacities: %w", err)
	}
	defer rows.Close()

	out := make(map[uuid.UUID]riderCapacityInfo, len(ids))
	for rows.Next() {
		var (
			id   uuid.UUID
			info riderCapacityInfo
		)
		if err := rows.Scan(&id, &info.capacity, &info.activeOrders); err != nil {
			return nil, fmt.Errorf("scan rider capacity: %w", err)
		}
		out[id] = info
	}
	return out, rows.Err()
}

func loadActiveOrderRoutes(ctx context.Context, pool *pgxpool.Pool, ids []uuid.UUID) (map[uuid.UUID][]activeOrderRoute, error) {
	rows, err := pool.Query(ctx, `
		SELECT o.rider_id, o.id, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.rider_id = ANY($1) AND o.status = 'READY'
	`, ids)
	if err != nil {
		return nil, fmt.Errorf("query active rider orders: %w", err)
	}
	defer rows.Close()

	out := make(map[uuid.UUID][]activeOrderRoute)
	for rows.Next() {
		var (
			riderID uuid.UUID
			route   activeOrderRoute
		)
		if err := rows.Scan(&riderID, &route.orderID, &route.pickup.Lat, &route.pickup.Lng, &route.dropoff.Lat, &route.dropoff.Lng); err != nil {
			return nil, fmt.Errorf("scan active rider order: %w", err)
		}
		out[riderID] = append(out[riderID], route)
	}
	return out, rows.Err()
}

func loadRedisCooldowns(ctx context.Context, rdb *redis.Client, ids []uuid.UUID, logger *slog.Logger) map[uuid.UUID]struct{} {
	out := make(map[uuid.UUID]struct{})
	if rdb == nil || len(ids) == 0 {
		return out
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = domain.RiderCooldownKey(id)
	}
	vals, err := rdb.MGet(ctx, keys...).Result()
	if err != nil {
		if logger != nil {
			logger.WarnContext(ctx, "redis cooldown mget failed", slog.String("error", err.Error()))
		}
		return out
	}
	for i, val := range vals {
		if val != nil && i < len(ids) {
			out[ids[i]] = struct{}{}
		}
	}
	return out
}

func findNearbyForDispatch(
	ctx context.Context,
	locator domain.RiderLocator,
	lat, lng, radiusKM float64,
) ([]domain.NearbyRider, error) {
	if bp, ok := locator.(domain.BatchPruneLocator); ok {
		return bp.FindNearbyOnlineNoPrune(ctx, lat, lng, radiusKM)
	}
	return locator.FindNearbyOnline(ctx, lat, lng, radiusKM)
}

func pruneStaleRidersOnce(ctx context.Context, locator domain.RiderLocator) error {
	if bp, ok := locator.(domain.BatchPruneLocator); ok {
		_, err := bp.PruneStaleRiders(ctx)
		return err
	}
	return nil
}
