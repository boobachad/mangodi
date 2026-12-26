package integration_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFreedSlotFastPathOnDeliveredDispatchesWaitingOrder(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: true})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 1, 1, 12.9716, 77.5946)
	rider := actors.Riders[0]
	rest := actors.Restaurants[0]
	cust := actors.Customers[0]

	// Seed an active PICKED_UP order occupying rider's only slot (capacity=1, active_orders=1).
	activeOrder := uuid.New()
	_, err := stack.pools.API.Exec(t.Context(), `
		UPDATE riders SET active_orders = 1 WHERE id = $1
	`, rider.ID)
	require.NoError(t, err)
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at, picked_up_at)
		VALUES ($1, $2, $3, $4, 'PICKED_UP', 'PAID', 20000, '[]'::jsonb, 12.9800, 77.6000, 5, clock_timestamp(), clock_timestamp(), clock_timestamp(), clock_timestamp())
	`, activeOrder, cust.ID, rest.ID, rider.ID)
	require.NoError(t, err)

	// Seed a waiting READY unassigned order (not enqueued to River, simulating a stranded order).
	waitingOrder := uuid.New()
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 25000, '[]'::jsonb, 12.9810, 77.6010, 3, clock_timestamp(), clock_timestamp())
	`, waitingOrder, cust.ID, rest.ID)
	require.NoError(t, err)

	code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", activeOrder), rider.Token, nil, map[string]string{"status": "DELIVERED"})
	require.Equal(t, http.StatusOK, code, string(raw))

	var offeredOrder uuid.UUID
	require.Eventually(t, func() bool {
		qErr := stack.pools.API.QueryRow(t.Context(), `
			SELECT order_id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'
		`, rider.ID).Scan(&offeredOrder)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	assert.Equal(t, waitingOrder, offeredOrder, "freed-slot fast path must dispatch waiting READY order upon DELIVERED")
}

func TestFreedSlotFastPathOnCancelledAndCapacity2To1(t *testing.T) {
	stack := startStack(t, stackOpts{startRiver: true})
	defer stack.closeAndAssertNoLeaks(t)

	actors := stack.seedActors(t, 1, 1, 2, 2, 12.9716, 77.5946)
	rider := actors.Riders[0]
	rest := actors.Restaurants[0]
	cust1 := actors.Customers[0]
	cust2 := actors.Customers[1]

	_, err := stack.pools.API.Exec(t.Context(), `UPDATE riders SET active_orders = 2 WHERE id = $1`, rider.ID)
	require.NoError(t, err)

	o1 := uuid.New()
	o2 := uuid.New()
	for _, id := range []uuid.UUID{o1, o2} {
		_, err = stack.pools.API.Exec(t.Context(), `
			INSERT INTO orders (id, customer_id, restaurant_id, rider_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at, assigned_at)
			VALUES ($1, $2, $3, $4, 'READY', 'PAID', 20000, '[]'::jsonb, 12.9800, 77.6000, 3, clock_timestamp(), clock_timestamp(), clock_timestamp())
		`, id, cust1.ID, rest.ID, rider.ID)
		require.NoError(t, err)
	}

	waitingOrder := uuid.New()
	_, err = stack.pools.API.Exec(t.Context(), `
		INSERT INTO orders (id, customer_id, restaurant_id, status, payment_status, total_scaled, items, dropoff_lat, dropoff_lng, event_seq, paid_at, ready_at)
		VALUES ($1, $2, $3, 'READY', 'PAID', 25000, '[]'::jsonb, 12.9810, 77.6005, 3, clock_timestamp(), clock_timestamp())
	`, waitingOrder, cust2.ID, rest.ID)
	require.NoError(t, err)

	code, _, raw := stack.doJSON(t, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", o1), rest.Token, nil, map[string]string{"status": "CANCELLED"})
	require.Equal(t, http.StatusOK, code, string(raw))

	var offeredOrder uuid.UUID
	require.Eventually(t, func() bool {
		qErr := stack.pools.API.QueryRow(t.Context(), `
			SELECT order_id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'
		`, rider.ID).Scan(&offeredOrder)
		return qErr == nil
	}, 5*time.Second, 50*time.Millisecond)

	assert.Equal(t, waitingOrder, offeredOrder, "freed-slot fast path must dispatch waiting READY order on CANCELLED (2->1)")
}
