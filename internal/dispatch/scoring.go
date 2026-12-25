package dispatch

import (
	"cmp"
	"context"
	"fmt"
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

type rankedCandidate struct {
	riderID   uuid.UUID
	isBatched bool
	score     float64
}

func surgeRadiiKM() []float64 {
	return []float64{3, 6, 10, 25}
}

func findRankedCandidates(
	ctx context.Context,
	pool *pgxpool.Pool,
	_ *redis.Client,
	locator domain.RiderLocator,
	ord orderContext,
) ([]rankedCandidate, error) {
	for _, radiusKM := range surgeRadiiKM() {
		nearby, err := locator.FindNearbyOnline(ctx, ord.pickup.Lat, ord.pickup.Lng, radiusKM)
		if err != nil {
			return nil, fmt.Errorf("find nearby riders (%.0fkm): %w", radiusKM, err)
		}
		if len(nearby) == 0 {
			continue
		}

		candidates, err := scoreNearbyRiders(ctx, pool, nearby)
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
	nearby []domain.NearbyRider,
) ([]rankedCandidate, error) {
	ids := make([]uuid.UUID, 0, len(nearby))
	for _, nr := range nearby {
		ids = append(ids, nr.RiderID)
	}

	capacities, err := loadRiderCapacities(ctx, pool, ids)
	if err != nil {
		return nil, err
	}

	ranked := make([]rankedCandidate, 0, len(nearby))
	for _, nr := range nearby {
		capInfo, ok := capacities[nr.RiderID]
		if !ok || capInfo.activeOrders >= capInfo.capacity || capInfo.activeOrders != 0 {
			continue
		}

		ranked = append(ranked, rankedCandidate{
			riderID:   nr.RiderID,
			isBatched: false,
			score:     float64(domain.TravelSeconds(nr.DistanceKM)),
		})
	}

	slices.SortFunc(ranked, compareRankedCandidates)
	return ranked, nil
}

func compareRankedCandidates(a, b rankedCandidate) int {
	if c := cmp.Compare(a.score, b.score); c != 0 {
		return c
	}
	return cmp.Compare(a.riderID.String(), b.riderID.String())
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
