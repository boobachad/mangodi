package eval

import (
	"context"
	"fmt"
	"log/slog"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/boobachad/mangodi/internal/domain"
)

func (h *Handler) preflightRedis(ctx context.Context) error {
	if err := h.redis.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis preflight ping: %w", err)
	}
	if err := h.seedScript.Load(ctx, h.redis).Err(); err != nil {
		return fmt.Errorf("redis preflight script load: %w", err)
	}
	return nil
}

func (h *Handler) compensateSeededActors(ctx context.Context, out *SeedActorsOutput) {
	allIDs := make([]uuid.UUID, 0, len(out.Body.Riders)+len(out.Body.Restaurants)+len(out.Body.Customers))
	riderIDs := make([]uuid.UUID, 0, len(out.Body.Riders))
	restIDs := make([]uuid.UUID, 0, len(out.Body.Restaurants))
	for _, r := range out.Body.Riders {
		riderIDs = append(riderIDs, r.ID)
		allIDs = append(allIDs, r.ID)
	}
	for _, r := range out.Body.Restaurants {
		restIDs = append(restIDs, r.ID)
		allIDs = append(allIDs, r.ID)
	}
	for _, c := range out.Body.Customers {
		allIDs = append(allIDs, c.ID)
	}
	if len(allIDs) == 0 {
		return
	}

	compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()

	tx, err := h.pool.Begin(compCtx)
	if err != nil {
		h.logCompensateErr(compCtx, "begin eval compensation tx", err)
		return
	}
	defer func() {
		_ = tx.Rollback(compCtx)
	}()

	if !h.execCompensateDelete(compCtx, tx, `DELETE FROM riders WHERE id = ANY($1::uuid[])`, "riders", riderIDs) {
		return
	}
	if !h.execCompensateDelete(compCtx, tx, `DELETE FROM restaurants WHERE id = ANY($1::uuid[])`, "restaurants", restIDs) {
		return
	}
	if !h.execCompensateDelete(compCtx, tx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, "users", allIDs) {
		return
	}
	if err := tx.Commit(compCtx); err != nil {
		h.logCompensateErr(compCtx, "commit eval compensation tx", err)
	}
}

func (h *Handler) execCompensateDelete(ctx context.Context, tx pgx.Tx, query, table string, ids []uuid.UUID) bool {
	if len(ids) == 0 {
		return true
	}
	if _, err := tx.Exec(ctx, query, ids); err != nil {
		h.logCompensateErr(ctx, "delete eval "+table, err)
		return false
	}
	return true
}

func (h *Handler) logCompensateErr(ctx context.Context, op string, err error) {
	if h.logger == nil {
		return
	}
	h.logger.ErrorContext(ctx, "eval actor compensation failed",
		slog.String("op", op),
		slog.String("error", err.Error()),
	)
}

func (h *Handler) persistActorsTx(
	ctx context.Context,
	near domain.Coords,
	capacity, numRestaurants, numRiders, numCustomers int,
	out *SeedActorsOutput,
	riderCoords *[]seededRiderCoord,
) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin eval seed tx: %w", err)
	}
	defer func() {
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.Rollback(rbCtx)
	}()

	batch := &pgx.Batch{}
	if err := h.queueRestaurants(batch, near, numRestaurants, &out.Body.Restaurants); err != nil {
		return err
	}
	if err := h.queueRiders(batch, near, capacity, numRiders, &out.Body.Riders, riderCoords); err != nil {
		return err
	}
	if err := h.queueCustomers(batch, numCustomers, &out.Body.Customers); err != nil {
		return err
	}
	if err := execSeedBatch(ctx, tx, batch); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit eval seed tx: %w", err)
	}
	return nil
}

func execSeedBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch) error {
	if batch.Len() == 0 {
		return nil
	}
	br := tx.SendBatch(ctx, batch)
	for i := range batch.Len() {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("eval seed batch item %d: %w", i, err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("close eval seed batch: %w", err)
	}
	return nil
}

func (h *Handler) queueRestaurants(
	batch *pgx.Batch,
	near domain.Coords,
	count int,
	dest *[]SeededActor,
) error {
	for i := range count {
		id := uuid.New()
		// restaurants[0] MUST be at exact near (0 jitter) for deterministic nearest-rider tests.
		coords := near
		if i > 0 {
			coords = jitterCoords(near, i, count, maxRestaurantJitterM)
		}
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleRestaurant), fmt.Sprintf("eval-restaurant-%d", i))
		batch.Queue(`INSERT INTO restaurants (id, lat, lng) VALUES ($1, $2, $3)`,
			id, coords.Lat, coords.Lng)
		tok, err := h.auth.IssueToken(id, domain.RoleRestaurant, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue restaurant token: %w", err)
		}
		*dest = append(*dest, SeededActor{ID: id, Token: tok})
	}
	return nil
}

func (h *Handler) queueRiders(
	batch *pgx.Batch,
	near domain.Coords,
	capacity, count int,
	dest *[]SeededRider,
	coordsOut *[]seededRiderCoord,
) error {
	for i := range count {
		id := uuid.New()
		coords := jitterCoords(near, i+1, count+1, maxRiderJitterM)
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleRider), fmt.Sprintf("eval-rider-%d", i))
		batch.Queue(`INSERT INTO riders (id, capacity, active_orders) VALUES ($1, $2, 0)`,
			id, capacity)
		tok, err := h.auth.IssueToken(id, domain.RoleRider, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue rider token: %w", err)
		}
		*dest = append(*dest, SeededRider{ID: id, Token: tok, Capacity: capacity})
		*coordsOut = append(*coordsOut, seededRiderCoord{id: id, lat: coords.Lat, lng: coords.Lng})
	}
	return nil
}

func (h *Handler) queueCustomers(
	batch *pgx.Batch,
	count int,
	dest *[]SeededActor,
) error {
	for i := range count {
		id := uuid.New()
		batch.Queue(`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			id, string(domain.RoleCustomer), fmt.Sprintf("eval-customer-%d", i))
		tok, err := h.auth.IssueToken(id, domain.RoleCustomer, seedTokenTTL)
		if err != nil {
			return fmt.Errorf("issue customer token: %w", err)
		}
		*dest = append(*dest, SeededActor{ID: id, Token: tok})
	}
	return nil
}

func (h *Handler) seedRidersRedis(ctx context.Context, riders []seededRiderCoord) error {
	if len(riders) == 0 {
		return nil
	}
	seedCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), redisSeedTimeout)
	defer cancel()

	err := h.execSeedPipeline(seedCtx, riders)
	if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
		if loadErr := h.seedScript.Load(seedCtx, h.redis).Err(); loadErr != nil {
			return fmt.Errorf("reload rider seed script: %w", loadErr)
		}
		err = h.execSeedPipeline(seedCtx, riders)
	}
	if err != nil {
		return fmt.Errorf("seed %d riders in redis: %w", len(riders), err)
	}
	return nil
}

func (h *Handler) execSeedPipeline(ctx context.Context, riders []seededRiderCoord) error {
	keys := []string{domain.RedisKeyRidersGeo, domain.RedisKeyRidersSeen}
	pipe := h.redis.Pipeline()
	for _, r := range riders {
		h.seedScript.EvalSha(ctx, pipe, keys, r.lng, r.lat, r.id.String())
	}
	_, err := pipe.Exec(ctx)
	return err
}

func jitterCoords(center domain.Coords, index, total int, maxMeters float64) domain.Coords {
	if total <= 0 || maxMeters <= 0 {
		return center
	}
	frac := math.Sqrt(float64(index) / float64(total))
	radiusM := maxMeters * frac
	angle := float64(index) * goldenAngleRad

	dy := radiusM * math.Sin(angle)
	dx := radiusM * math.Cos(angle)

	cosLat := math.Cos(center.Lat * math.Pi / 180.0)
	if math.Abs(cosLat) < 0.1 {
		cosLat = 0.1
	}

	lat := clamp(center.Lat+dy/metersPerDegreeLat, -89.9999, 89.9999)
	lng := clamp(center.Lng+dx/(metersPerDegreeLat*cosLat), -179.9999, 179.9999)
	return domain.Coords{Lat: lat, Lng: lng}
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
