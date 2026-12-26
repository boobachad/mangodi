package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWaveAOpenAPISchemasAndMaxBodyBytes(t *testing.T) {
	s := startStack(t, stackOpts{})
	defer s.closeAndAssertNoLeaks(t)

	// /openapi.json must declare requestBody schemas for all 4 RawBody POST routes.
	reqSpec, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.httpSrv.URL+"/openapi.json", nil)
	require.NoError(t, err)
	resp, err := s.client.Do(reqSpec)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var spec struct {
		Paths map[string]map[string]struct {
			RequestBody *struct {
				Content map[string]struct {
					Schema map[string]any `json:"schema"`
				} `json:"content"`
			} `json:"requestBody"`
		} `json:"paths"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&spec))

	for _, path := range []string{
		"/api/orders",
		"/api/payments/webhook",
		"/api/riders/{id}/location",
		"/api/support/ask",
	} {
		op, ok := spec.Paths[path]["post"]
		require.True(t, ok, "missing POST operation for %s", path)
		require.NotNil(t, op.RequestBody, "missing requestBody schema on POST %s", path)
		mt, hasJSON := op.RequestBody.Content["application/json"]
		require.True(t, hasJSON, "missing application/json media type on POST %s", path)
		require.NotEmpty(t, mt.Schema, "empty schema on POST %s", path)
	}

	// Oversized payloads must be rejected with 413 PAYLOAD_TOO_LARGE.
	actors := s.seedActors(t, 1, 1, 1, 2, 12.9716, 77.5946)
	big65KB := `{"pad":"` + strings.Repeat("a", 65*1024) + `"}`
	big1MBPlus := `{"pad":"` + strings.Repeat("a", (1<<20)+1024) + `"}`

	cases := []struct {
		name    string
		path    string
		headers map[string]string
		body    string
	}{
		{
			name: "webhook_over_64KB",
			path: "/api/payments/webhook",
			headers: map[string]string{
				"X-Signature": "t=1700000000,v1=deadbeef",
			},
			body: big65KB,
		},
		{
			name: "location_over_64KB",
			path: fmt.Sprintf("/api/riders/%s/location", actors.Riders[0].ID),
			headers: map[string]string{
				"Authorization": "Bearer " + actors.Riders[0].Token,
			},
			body: big65KB,
		},
		{
			name: "support_over_64KB",
			path: "/api/support/ask",
			headers: map[string]string{
				"Authorization": "Bearer " + actors.Customers[0].Token,
			},
			body: big65KB,
		},
		{
			name: "orders_over_1MB",
			path: "/api/orders",
			headers: map[string]string{
				"Authorization":   "Bearer " + actors.Customers[0].Token,
				"Idempotency-Key": "rl-oversized-order-1",
			},
			body: big1MBPlus,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, s.httpSrv.URL+tc.path, bytes.NewBufferString(tc.body))
			require.NoError(t, reqErr)
			req.Header.Set("Content-Type", "application/json")
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			r, doErr := s.client.Do(req)
			require.NoError(t, doErr)
			defer func() { _ = r.Body.Close() }()

			assert.Equal(t, http.StatusRequestEntityTooLarge, r.StatusCode)
			var env struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&env))
			assert.Equal(t, "PAYLOAD_TOO_LARGE", env.Error.Code)
		})
	}
}
