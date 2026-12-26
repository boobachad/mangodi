package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFireOrderRecordsCreationFailureAndFailsExitGate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/orders" {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"RATE_LIMITED","message":"slow down","details":[]}}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sim := &simulator{
		baseURL:            srv.URL,
		webhookSecret:      "whsec_test",
		client:             &http.Client{Timeout: 5 * time.Second},
		sseClient:          &http.Client{Timeout: 0},
		ordersByID:         make(map[string]*orderRecord),
		assignedRider:      make(map[string]string),
		riderActiveCount:   make(map[string]int),
		lateOfferTriggered: make(map[string]bool),
		ignoredOfferIDs:    make(map[string]bool),
		raceOfferTriggered: make(map[string]bool),
		completedOrders:    make(map[string]bool),
		actors: seedActorsResponse{
			Restaurants: []seededActor{{ID: "rest-1", Token: "tok-r"}},
			Customers:   []seededActor{{ID: "cust-1", Token: "tok-c"}},
		},
	}

	// Mark all other exit-gate invariants green so only order creation failure is under test.
	sim.sseLocationTicks.Store(1)
	sim.forgedTotal.Store(1)
	sim.forged401.Store(1)
	sim.staleTotal.Store(1)
	sim.stale401.Store(1)
	sim.lateAcceptTotal.Store(1)
	sim.lateAccept409.Store(1)
	sim.duplicateWebhookTotal.Store(1)
	sim.duplicateWebhookOK.Store(1)
	sim.supportTotal.Store(1)
	sim.supportOK.Store(1)

	var sseWG sync.WaitGroup
	sim.fireOrder(t.Context(), t.Context(), 0, &sseWG)
	sseWG.Wait()

	require.Equal(t, int64(1), sim.ordersCreatedFailed.Load())
	require.Empty(t, sim.ordersByID)

	err := sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "orders_created_failed=1")
	require.Contains(t, err.Error(), "orders_created=0 (want 1)")
}

func TestCheckExitGateFailsWhenEvalMetricsUnavailable(t *testing.T) {
	sim := &simulator{
		ordersByID: map[string]*orderRecord{
			"order-1": {ID: "order-1"},
		},
	}
	sim.sseLocationTicks.Store(1)
	sim.forgedTotal.Store(1)
	sim.forged401.Store(1)
	sim.staleTotal.Store(1)
	sim.stale401.Store(1)
	sim.lateAcceptTotal.Store(1)
	sim.lateAccept409.Store(1)
	sim.duplicateWebhookTotal.Store(1)
	sim.duplicateWebhookOK.Store(1)
	sim.supportTotal.Store(1)
	sim.supportOK.Store(1)

	err := sim.checkExitGate(1, 0, evalMetricsSnapshot{}, errors.New("HTTP 404"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "eval_metrics_unavailable")

	err = sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 0}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "offers_expired=0")

	err = sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1}, nil)
	require.NoError(t, err)
}

func TestFireOrderUsesRunScopedWebhookEventIDsAndReplaysSameID(t *testing.T) {
	var (
		mu      sync.Mutex
		seenIDs []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/orders":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"order-1"}`))
		case "/api/payments/webhook":
			var body struct {
				ID string `json:"id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			seenIDs = append(seenIDs, body.ID)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	newSim := func(runID string) *simulator {
		return &simulator{
			baseURL:            srv.URL,
			webhookSecret:      "whsec_test",
			runID:              runID,
			client:             &http.Client{Timeout: 5 * time.Second},
			sseClient:          &http.Client{Timeout: 0},
			ordersByID:         make(map[string]*orderRecord),
			assignedRider:      make(map[string]string),
			riderActiveCount:   make(map[string]int),
			lateOfferTriggered: make(map[string]bool),
			ignoredOfferIDs:    make(map[string]bool),
			raceOfferTriggered: make(map[string]bool),
			completedOrders:    make(map[string]bool),
			actors: seedActorsResponse{
				Restaurants: []seededActor{{ID: "rest-1", Token: "tok-r"}},
				Customers:   []seededActor{{ID: "cust-1", Token: "tok-c"}},
			},
		}
	}

	var sseWG sync.WaitGroup
	// idx=10 avoids SSE listener and triggers both primary + duplicate webhook.
	newSim("runA").fireOrder(t.Context(), t.Context(), 10, &sseWG)
	newSim("runB").fireOrder(t.Context(), t.Context(), 10, &sseWG)
	sseWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{
		"evt-sim-runA-10",
		"evt-sim-runA-10",
		"evt-sim-runB-10",
		"evt-sim-runB-10",
	}, seenIDs)
}

func TestParseSSEStreamWireChecks(t *testing.T) {
	validStream := strings.Join([]string{
		"event: snapshot",
		`data: {"status":"PLACED"}`,
		"",
		"event: state_event",
		`data: {"status":"READY"}`,
		"",
		"event: location_tick",
		`data: {"status":"PICKED_UP"}`,
		"",
		"event: state_event",
		`data: {"status":"DELIVERED"}`,
		"",
	}, "\n")

	simOK := &simulator{}
	simOK.parseSSEStream(strings.NewReader(validStream))
	require.Equal(t, int64(0), simOK.sseWireViolations.Load())
	require.Equal(t, int64(1), simOK.sseLocationTicks.Load())

	// Out-of-order status (READY -> PLACED) and missing snapshot-first must record wire violations.
	badStream := strings.Join([]string{
		"event: state_event",
		`data: {"status":"READY"}`,
		"",
		"event: state_event",
		`data: {"status":"PLACED"}`,
		"",
	}, "\n")
	simBad := &simulator{}
	simBad.parseSSEStream(strings.NewReader(badStream))
	require.Equal(t, int64(2), simBad.sseWireViolations.Load())
}

func TestCheckExitGateGoroutineDeltaAndHijackBounds(t *testing.T) {
	sim := &simulator{
		ordersByID:        map[string]*orderRecord{"o1": {ID: "o1"}},
		initialGoroutines: 20,
	}
	sim.sseLocationTicks.Store(1)
	sim.forgedTotal.Store(1)
	sim.forged401.Store(1)
	sim.staleTotal.Store(1)
	sim.stale401.Store(1)
	sim.lateAcceptTotal.Store(1)
	sim.lateAccept409.Store(1)
	sim.duplicateWebhookTotal.Store(1)
	sim.duplicateWebhookOK.Store(1)
	sim.supportTotal.Store(1)
	sim.supportOK.Store(1)

	err := sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1, Goroutines: 60}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "goroutine_delta=40")

	// Subtracting idle HTTP keep-alive connections prevents false CloudFront pool failures.
	err = sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1, Goroutines: 135, IdleHTTPConns: 100}, nil)
	require.NoError(t, err)

	// Non-zero baseline idle connections are subtracted symmetrically.
	sim.initialGoroutines = 30
	sim.initialIdleHTTPConns = 10
	err = sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1, Goroutines: 60, IdleHTTPConns: 5}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "goroutine_delta=35")

	// Active SSE streams > 0 must hard-fail the exit gate.
	err = sim.checkExitGate(1, 0, evalMetricsSnapshot{OffersExpired: 1, ActiveSSEStreams: 2, Goroutines: 30, IdleHTTPConns: 10}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "active_sse_streams=2")
}

func TestDoJSONClassifiesLatencyBuckets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sim := &simulator{
		baseURL: srv.URL,
		client:  &http.Client{Timeout: 5 * time.Second},
	}

	_, _, err := sim.doJSON(t.Context(), http.MethodGet, "/api/riders/r1/offers?limit=1", "", nil, nil)
	require.NoError(t, err)
	_, _, err = sim.doJSON(t.Context(), http.MethodPost, "/api/support/ask", "", nil, map[string]string{"question": "hi"})
	require.NoError(t, err)
	_, _, err = sim.doJSON(t.Context(), http.MethodPost, "/api/orders", "", nil, map[string]string{})
	require.NoError(t, err)
	_, _, err = sim.doJSON(t.Context(), http.MethodPost, "/api/riders/r1/location", "", nil, map[string]float64{"lat": 12.9, "lng": 77.5})
	require.NoError(t, err)

	pollN, _, _, _ := sim.bucketPercentiles("poll")
	supN, _, _, _ := sim.bucketPercentiles("support")
	writeN, _, _, _ := sim.bucketPercentiles("write")
	require.Equal(t, 1, pollN)
	require.Equal(t, 1, supN)
	require.Equal(t, 2, writeN)
	require.Len(t, sim.latencies, 4)
}

func TestNewSimulatorHTTPClientUsesDedicatedTransport(t *testing.T) {
	t.Parallel()

	c1 := newSimulatorHTTPClient(15 * time.Second)
	c2 := newSimulatorHTTPClient(0)

	tr1, ok1 := c1.Transport.(*http.Transport)
	tr2, ok2 := c2.Transport.(*http.Transport)
	require.True(t, ok1)
	require.True(t, ok2)
	require.NotSame(t, http.DefaultTransport, tr1)
	require.NotSame(t, tr1, tr2)
	require.Equal(t, 100, tr1.MaxIdleConnsPerHost)
	require.Equal(t, 100, tr2.MaxIdleConnsPerHost)
	require.Equal(t, 15*time.Second, c1.Timeout)
	require.Equal(t, time.Duration(0), c2.Timeout)
}
