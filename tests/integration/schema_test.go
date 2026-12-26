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

	_ = riderID
}
