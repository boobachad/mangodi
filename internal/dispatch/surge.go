package dispatch

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	starvationThresholdSec = 120.0
	starvationBoostSec     = 180.0
	surgeBoostScaleSec     = 60.0
	surgeBoostCapSec       = 180.0
	zoneSupplyRadiusKM     = 1.5
	maxPriorityBatchOrders = 250
	retryBackoffBase       = 3 * time.Second
	retryBackoffMax        = 30 * time.Second
)

// zoneCell represents a ~1.11 km lat/lng grid cell (0.01 degree buckets).
type zoneCell struct {
	latBucket int64
	lngBucket int64
}

func zoneForCoords(c domain.Coords) zoneCell {
	return zoneCell{
		latBucket: int64(math.Round(c.Lat * 100)),
		lngBucket: int64(math.Round(c.Lng * 100)),
	}
}

func (z zoneCell) center() domain.Coords {
	return domain.Coords{
		Lat: float64(z.latBucket) / 100.0,
		Lng: float64(z.lngBucket) / 100.0,
	}
}

type prioritizedOrder struct {
	ord      orderContext
	priority float64
}

func RetryBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return retryBackoffBase
	}
	shift := min(attempt-1, 4)
	delay := retryBackoffBase << shift
	return min(delay, retryBackoffMax)
}

func loadWaitingReadyOrders(ctx context.Context, pool *pgxpool.Pool) ([]orderContext, error) {
	rows, err := pool.Query(ctx, `
		SELECT o.id, r.lat, r.lng, o.dropoff_lat, o.dropoff_lng, COALESCE(o.ready_at, o.created_at), o.created_at
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.status = 'READY'
		  AND o.rider_id IS NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM dispatch_offers d
		      WHERE d.order_id = o.id AND d.status = 'PENDING'
		  )
		ORDER BY COALESCE(o.ready_at, o.created_at) ASC, o.id ASC
		LIMIT $1
	`, maxPriorityBatchOrders)
	if err != nil {
		return nil, fmt.Errorf("load waiting ready orders: %w", err)
	}
	defer rows.Close()

	out := make([]orderContext, 0)
	for rows.Next() {
		var ord orderContext
		if err := rows.Scan(
			&ord.orderID,
			&ord.pickup.Lat, &ord.pickup.Lng,
			&ord.dropoff.Lat, &ord.dropoff.Lng,
			&ord.readyAt, &ord.createdAt,
		); err != nil {
			return nil, fmt.Errorf("scan waiting ready order: %w", err)
		}
		out = append(out, ord)
	}
	return out, rows.Err()
}

func prioritizeOrders(
	ctx context.Context,
	pool *pgxpool.Pool,
	locator domain.RiderLocator,
	orders []orderContext,
	now time.Time,
	logger *slog.Logger,
) []prioritizedOrder {
	zoneDemand := make(map[zoneCell]int, len(orders))
	for _, ord := range orders {
		zoneDemand[zoneForCoords(ord.pickup)]++
	}

	zoneSupply := computeZoneSupplySlotsWithLogger(ctx, pool, locator, zoneDemand, logger)

	ranked := make([]prioritizedOrder, 0, len(orders))
	for _, ord := range orders {
		z := zoneForCoords(ord.pickup)
		demand := zoneDemand[z]
		supply := max(zoneSupply[z], 1)

		waitSec := max(now.Sub(ord.readyAt).Seconds(), 0)
		zoneRatio := float64(demand) / float64(supply)
		surgeBoost := 0.0
		if zoneRatio > 1.0 {
			surgeBoost = min((zoneRatio-1.0)*surgeBoostScaleSec, surgeBoostCapSec)
		}
		starvationBoost := 0.0
		if waitSec >= starvationThresholdSec {
			starvationBoost = starvationBoostSec
		}

		ranked = append(ranked, prioritizedOrder{
			ord:      ord,
			priority: waitSec + surgeBoost + starvationBoost,
		})
	}

	slices.SortFunc(ranked, comparePrioritizedOrders)
	return ranked
}

func computeZoneSupplySlots(
	ctx context.Context,
	pool *pgxpool.Pool,
	locator domain.RiderLocator,
	zoneDemand map[zoneCell]int,
) map[zoneCell]int {
	return computeZoneSupplySlotsWithLogger(ctx, pool, locator, zoneDemand, nil)
}

func computeZoneSupplySlotsWithLogger(
	ctx context.Context,
	pool *pgxpool.Pool,
	locator domain.RiderLocator,
	zoneDemand map[zoneCell]int,
	logger *slog.Logger,
) map[zoneCell]int {
	supply := make(map[zoneCell]int, len(zoneDemand))
	if locator == nil || len(zoneDemand) == 0 {
		return supply
	}

	zoneNearby, uniqueIDs := collectUniqueZoneRiders(ctx, locator, zoneDemand, supply)
	if len(uniqueIDs) == 0 {
		return supply
	}

	caps, err := loadRiderCapacities(ctx, pool, uniqueIDs)
	if err != nil && logger != nil {
		logger.WarnContext(ctx, "load rider capacities failed; falling back to rider count", slog.String("error", err.Error()))
	}
	for z, nearby := range zoneNearby {
		if err != nil {
			supply[z] = len(nearby)
			continue
		}
		slots := 0
		for _, nr := range nearby {
			if info, ok := caps[nr.RiderID]; ok {
				slots += max(info.capacity-info.activeOrders, 0)
			}
		}
		supply[z] = slots
	}
	return supply
}

func collectUniqueZoneRiders(
	ctx context.Context,
	locator domain.RiderLocator,
	zoneDemand map[zoneCell]int,
	supply map[zoneCell]int,
) (map[zoneCell][]domain.NearbyRider, []uuid.UUID) {
	zoneNearby := make(map[zoneCell][]domain.NearbyRider, len(zoneDemand))
	uniqueSet := make(map[uuid.UUID]struct{})
	uniqueIDs := make([]uuid.UUID, 0)
	for z := range zoneDemand {
		center := z.center()
		nearby, err := findNearbyForDispatch(ctx, locator, center.Lat, center.Lng, zoneSupplyRadiusKM)
		if err != nil || len(nearby) == 0 {
			supply[z] = 0
			continue
		}
		zoneNearby[z] = nearby
		for _, nr := range nearby {
			if _, seen := uniqueSet[nr.RiderID]; seen {
				continue
			}
			uniqueSet[nr.RiderID] = struct{}{}
			uniqueIDs = append(uniqueIDs, nr.RiderID)
		}
	}
	return zoneNearby, uniqueIDs
}

func comparePrioritizedOrders(a, b prioritizedOrder) int {
	// Higher priority first.
	if c := cmp.Compare(b.priority, a.priority); c != 0 {
		return c
	}
	// FIFO tie-break: earlier ready_at first.
	if c := a.ord.readyAt.Compare(b.ord.readyAt); c != 0 {
		return c
	}
	return cmp.Compare(a.ord.orderID.String(), b.ord.orderID.String())
}
