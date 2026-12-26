package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
