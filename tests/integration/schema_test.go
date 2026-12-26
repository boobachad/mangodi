package integration_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requirePgConstraintErr(t *testing.T, err error, code, constraint string) {
	t.Helper()
	require.Error(t, err)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "expected *pgconn.PgError, got %T: %v", err, err)
	assert.Equal(t, code, pgErr.Code, "constraint %s SQLSTATE mismatch", constraint)
	assert.Equal(t, constraint, pgErr.ConstraintName, "unexpected constraint name")
}

func TestSchemaHardeningConstraintsAndIndexes(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: false})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)
	custID := actors.Customers[0].ID
	restID := actors.Restaurants[0].ID
	riderID := actors.Riders[0].ID

	_, err := stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'ACCEPTED', 'PENDING', 10000, '[]'::jsonb, 12.98, 77.60, 1)
	`, uuid.New(), custID, restID)
	requirePgConstraintErr(t, err, "23514", "chk_paid_before_accept")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'PICKED_UP', 'PAID', 10000, '[]'::jsonb, 12.98, 77.60, 1, clock_timestamp(), clock_timestamp())
	`, uuid.New(), custID, restID)
	requirePgConstraintErr(t, err, "23514", "chk_orders_rider_required")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, $4, 'PLACED', 'PENDING', 10000, '[]'::jsonb, 12.98, 77.60, 1)
	`, uuid.New(), custID, restID, riderID)
	requirePgConstraintErr(t, err, "23514", "chk_orders_rider_unassigned_early")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 10000, '[]'::jsonb, 12.98, 77.60, 1, clock_timestamp())
	`, uuid.New(), custID, restID)
	requirePgConstraintErr(t, err, "23514", "chk_orders_ready_at")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', 10000, '{}'::jsonb, 12.98, 77.60, 1)
	`, uuid.New(), custID, restID)
	requirePgConstraintErr(t, err, "23514", "chk_orders_items_array")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq)
		VALUES ($1, $2, $3, 'PLACED', 'PENDING', 10000, '[]'::jsonb, 95.0, 77.60, 1)
	`, uuid.New(), custID, restID)
	requirePgConstraintErr(t, err, "23514", "chk_orders_dropoff_lat_lng")

	badRestUser := uuid.New()
	_, err = stack.pools.API.Exec(t.Context(), `INSERT INTO users (id, role, name) VALUES ($1, 'restaurant', 'BadRest')`, badRestUser)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `INSERT INTO restaurants (id, lat, lng) VALUES ($1, -91.0, 77.60)`, badRestUser)
	requirePgConstraintErr(t, err, "23514", "chk_restaurants_lat_lng")

	validOrder := uuid.New()
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 10000, '[]'::jsonb, 12.98, 77.60, 3, clock_timestamp(), clock_timestamp())
	`, validOrder, custID, restID)
	require.NoError(t, err)

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO payment_events (event_id, order_id, event_type, amount_scaled)
		VALUES ('evt_zero', $1, 'payment.succeeded', 0)
	`, validOrder)
	requirePgConstraintErr(t, err, "23514", "payment_events_amount_scaled_check")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO payment_events (event_id, order_id, event_type, amount_scaled)
		VALUES ('evt_ok_1', $1, 'payment.succeeded', 10000)
	`, validOrder)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO payment_events (event_id, order_id, event_type, amount_scaled)
		VALUES ('evt_ok_2', $1, 'payment.succeeded', 10000)
	`, validOrder)
	requirePgConstraintErr(t, err, "23505", "uq_payment_events_one_applied_per_order")

	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO dispatch_offers (id, order_id, rider_id, attempt, status, expires_at, created_at)
		VALUES ($1, $2, $3, 1, 'EXPIRED', clock_timestamp() - INTERVAL '10 seconds', clock_timestamp())
	`, uuid.New(), validOrder, riderID)
	requirePgConstraintErr(t, err, "23514", "chk_dispatch_offers_expires_after_created")

	var idxExists bool
	require.NoError(t, stack.pools.API.QueryRow(t.Context(),
		`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename = 'dispatch_offers' AND indexname = 'idx_dispatch_offers_order_rider')`,
	).Scan(&idxExists))
	assert.True(t, idxExists, "idx_dispatch_offers_order_rider must exist")

	var restIdxExists bool
	require.NoError(t, stack.pools.API.QueryRow(t.Context(),
		`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'orders' AND indexname = 'idx_orders_restaurant_id')`,
	).Scan(&restIdxExists))
	assert.True(t, restIdxExists, "idx_orders_restaurant_id must exist")
}
