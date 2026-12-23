package orders_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestCreateOrderRejectsExcessItemsAndLongName(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	env := setupOrdersTestEnv(t)

	makeItems := func(n int, name string) []map[string]any {
		items := make([]map[string]any, n)
		for i := range n {
			items[i] = map[string]any{"name": name, "qty": 1, "price": 10}
		}
		return items
	}
	mustBody := func(v map[string]any) string {
		b, err := json.Marshal(v)
		require.NoError(t, err)
		return string(b)
	}
	countOrders := func() int {
		var c int
		require.NoError(t, env.pools.API.QueryRow(t.Context(), `SELECT COUNT(*) FROM orders`).Scan(&c))
		return c
	}
	decodeCode := func(body []byte) string {
		var e struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		require.NoError(t, json.Unmarshal(body, &e))
		return e.Error.Code
	}

	rec := env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, fmt.Sprintf("idem-101-%s", env.customerID), mustBody(map[string]any{
		"restaurant_id": env.restaurantID.String(),
		"items":         makeItems(101, "Idli"),
		"delivery_lat":  26.92,
		"delivery_lng":  75.79,
	}))
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	assert.Equal(t, string(domain.ErrCodeValidationError), decodeCode(rec.Body.Bytes()))
	assert.Equal(t, 0, countOrders())

	rec = env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, fmt.Sprintf("idem-100-%s", env.customerID), mustBody(map[string]any{
		"restaurant_id": env.restaurantID.String(),
		"items":         makeItems(100, "Idli"),
		"delivery_lat":  26.92,
		"delivery_lng":  75.79,
	}))
	require.Equal(t, http.StatusCreated, rec.Code)
	assert.Equal(t, 1, countOrders())

	rec = env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, fmt.Sprintf("idem-201b-%s", env.customerID), mustBody(map[string]any{
		"restaurant_id": env.restaurantID.String(),
		"items":         makeItems(1, strings.Repeat("a", 201)),
		"delivery_lat":  26.92,
		"delivery_lng":  75.79,
	}))
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	assert.Equal(t, string(domain.ErrCodeValidationError), decodeCode(rec.Body.Bytes()))
	assert.Equal(t, 1, countOrders())

	rec = env.doJSON(t, http.MethodPost, "/api/orders", env.customerTok, fmt.Sprintf("idem-200b-%s", env.customerID), mustBody(map[string]any{
		"restaurant_id": env.restaurantID.String(),
		"items":         makeItems(1, strings.Repeat("a", 200)),
		"delivery_lat":  26.92,
		"delivery_lng":  75.79,
	}))
	require.Equal(t, http.StatusCreated, rec.Code)
	assert.Equal(t, 2, countOrders())
}
