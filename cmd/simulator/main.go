package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type seededRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type seededActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type seedActorsResponse struct {
	Riders      []seededRider `json:"riders"`
	Restaurants []seededActor `json:"restaurants"`
	Customers   []seededActor `json:"customers"`
}

type evalMetricsSnapshot struct {
	OffersCreated        int64 `json:"offers_created"`
	OffersExpired        int64 `json:"offers_expired"`
	Accept409Expired     int64 `json:"accept_409_expired"`
	Accept409Assigned    int64 `json:"accept_409_assigned"`
	Accept409Capacity    int64 `json:"accept_409_capacity"`
	SupportFallbackCount int64 `json:"support_fallback_count"`
	ActiveSSEStreams     int64 `json:"active_sse_streams"`
	IdleHTTPConns        int64 `json:"idle_http_conns"`
	Goroutines           int   `json:"goroutines"`
}

type orderRecord struct {
	ID            string
	CustomerIdx   int
	RestaurantIdx int
	WantSSE       bool
	WantRace      bool
	WantLate      bool
}

type simulator struct {
	baseURL       string
	webhookSecret string
	databaseURL   string
	seed          int64
	runID         string
	client        *http.Client
	sseClient     *http.Client

	actors seedActorsResponse

	mu                    sync.Mutex
	latencies             []time.Duration
	pollLatencies         []time.Duration
	writeLatencies        []time.Duration
	supportLatencies      []time.Duration
	ordersByID            map[string]*orderRecord
	assignedRider         map[string]string
	riderActiveCount      map[string]int
	lateOfferTriggered    map[string]bool
	ignoredOfferIDs       map[string]bool
	raceOfferTriggered    map[string]bool
	completedOrders       map[string]bool
	ordersCreatedFailed   atomic.Int64
	doubleAssignments     atomic.Int64
	capacityViolations    atomic.Int64
	http5xx               atomic.Int64
	sseLocationTicks      atomic.Int64
	forgedTotal           atomic.Int64
	forged401             atomic.Int64
	staleTotal            atomic.Int64
	stale401              atomic.Int64
	lateAcceptTotal       atomic.Int64
	lateAccept409         atomic.Int64
	supportTotal          atomic.Int64
	supportOK             atomic.Int64
	raceWinnersTotal      atomic.Int64
	duplicateWebhookTotal atomic.Int64
	duplicateWebhookOK    atomic.Int64
	locationPingsSent     atomic.Int64
	totalHTTPRequests     atomic.Int64
	hijackAttempts        atomic.Int64
	hijackTotal           atomic.Int64
	hijack403             atomic.Int64
	doubleCreateTotal     atomic.Int64
	doubleCreateOK        atomic.Int64
	sseWireViolations     atomic.Int64
	initialGoroutines     int
	initialIdleHTTPConns  int64
}

func main() {
	var (
		baseURL       string
		webhookSecret string
		numOrders     int
		numRiders     int
		numRests      int
		numCusts      int
		duration      time.Duration
		drainTimeout  time.Duration
		databaseURL   string
		seed          int64
	)
	defaultSecret := os.Getenv("PAYMENT_WEBHOOK_SECRET")
	if defaultSecret == "" {
		defaultSecret = "whsec_aiopen_r2_test"
	}

	flag.StringVar(&baseURL, "base-url", "http://localhost:8080", "Target Tomato API base URL")
	flag.StringVar(&webhookSecret, "webhook-secret", defaultSecret, "HMAC webhook secret")
	flag.IntVar(&numOrders, "orders", 300, "Total orders to fire")
	flag.IntVar(&numRiders, "riders", 100, "Total riders to seed")
	flag.IntVar(&numRests, "restaurants", 20, "Total restaurants to seed")
	flag.IntVar(&numCusts, "customers", 100, "Total customers to seed")
	flag.DurationVar(&duration, "duration", 2*time.Minute, "Burst duration over which orders are fired")
	flag.DurationVar(&drainTimeout, "drain-timeout", 75*time.Second, "Max wait after burst for all orders to reach DELIVERED")
	flag.StringVar(&databaseURL, "database-url", "", "Optional Postgres DSN for direct post-run SQL invariant verification")
	flag.Int64Var(&seed, "seed", 0, "Optional deterministic run seed for reproducible run IDs")
	flag.Parse()

	baseURL = strings.TrimRight(baseURL, "/")
	runID := strconv.FormatInt(time.Now().UnixNano(), 36)
	if seed != 0 {
		runID = fmt.Sprintf("seed-%d", seed)
	}
	sim := &simulator{
		baseURL:            baseURL,
		webhookSecret:      webhookSecret,
		databaseURL:        databaseURL,
		seed:               seed,
		runID:              runID,
		client:             newSimulatorHTTPClient(15 * time.Second),
		sseClient:          newSimulatorHTTPClient(0),
		ordersByID:         make(map[string]*orderRecord, numOrders),
		assignedRider:      make(map[string]string, numOrders),
		riderActiveCount:   make(map[string]int, numRiders),
		lateOfferTriggered: make(map[string]bool),
		ignoredOfferIDs:    make(map[string]bool),
		raceOfferTriggered: make(map[string]bool),
		completedOrders:    make(map[string]bool, numOrders),
	}

	ctx, cancel := context.WithTimeout(context.Background(), duration+drainTimeout+60*time.Second)
	err := sim.run(ctx, numRiders, numRests, numCusts, numOrders, duration, drainTimeout)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "[SIM FAIL] %v\n", err)
		os.Exit(1)
	}
}

func (s *simulator) run(
	ctx context.Context,
	numRiders, numRests, numCusts, numOrders int,
	duration, drainTimeout time.Duration,
) error {
	startTime := time.Now()
	fmt.Printf("Tomato Chaos Simulator -> %s (%d riders, %d restaurants, %d customers, %d orders over %s)\n",
		s.baseURL, numRiders, numRests, numCusts, numOrders, duration)

	// Health check and baseline metrics snapshot.
	code, body, err := s.doJSON(ctx, http.MethodGet, "/healthz", "", nil, nil)
	if err != nil || code != http.StatusOK {
		return fmt.Errorf("healthz check failed: status=%d body=%s: %w", code, string(body), err)
	}
	if baseMetrics, bErr := s.fetchMetrics(ctx); bErr == nil {
		s.initialGoroutines = baseMetrics.Goroutines
		s.initialIdleHTTPConns = baseMetrics.IdleHTTPConns
	}

	// Seed actors via /api/eval/actors.
	if err := s.seedActors(ctx, numRiders, numRests, numCusts); err != nil {
		return fmt.Errorf("seed actors: %w", err)
	}
	fmt.Printf("Seeded %d riders (cap=2), %d restaurants, %d customers.\n",
		len(s.actors.Riders), len(s.actors.Restaurants), len(s.actors.Customers))

	// Start moving GPS pings (5s interval) for 90% of riders; leave last 10% silent (>65s offline cutoff).
	activeRiders := (len(s.actors.Riders) * 9) / 10
	if activeRiders < 1 {
		activeRiders = len(s.actors.Riders)
	}
	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup

	bgWG.Go(func() {
		s.runLocationStreamer(bgCtx, activeRiders)
	})
	bgWG.Go(func() {
		s.runProgressReporter(bgCtx, startTime, numOrders, 15*time.Second)
	})

	// Start rider offer-polling workers for active riders.
	var lateWG sync.WaitGroup
	var deliveryWG sync.WaitGroup
	for i := range activeRiders {
		bgWG.Add(1)
		go func(riderIdx int) {
			defer bgWG.Done()
			s.runRiderPoller(ctx, bgCtx, riderIdx, &lateWG, &deliveryWG)
		}(i)
	}

	// Fire orders paced evenly over duration, with SSE listeners, webhooks, and support queries.
	var sseWG sync.WaitGroup
	var orderWG sync.WaitGroup
	interval := max(duration/time.Duration(max(numOrders, 1)), time.Millisecond)

	ticker := time.NewTicker(interval)
	for i := range numOrders {
		if i > 0 {
			select {
			case <-ctx.Done():
				ticker.Stop()
				bgCancel()
				return ctx.Err()
			case <-ticker.C:
			}
		}
		orderWG.Add(1)
		go func(idx int) {
			defer orderWG.Done()
			s.fireOrder(ctx, bgCtx, idx, &sseWG)
		}(i)
	}
	ticker.Stop()
	orderWG.Wait()
	fmt.Printf("All %d orders fired in %s. Waiting for deliveries & late-accept checks to complete...\n",
		numOrders, time.Since(startTime).Round(time.Millisecond))

	// Wait for all orders to complete or hit drainTimeout.
	drainDeadline := time.Now().Add(drainTimeout)
	for time.Now().Before(drainDeadline) {
		s.mu.Lock()
		done := len(s.completedOrders)
		s.mu.Unlock()
		if done >= numOrders {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Wait for intentional t+31s late-accept goroutines and active delivery completions.
	lateWG.Wait()
	deliveryWG.Wait()

	// Stop background pollers, pingers, and SSE streams.
	bgCancel()
	sseWG.Wait()
	bgWG.Wait()

	// Verify persisted status of every created order via GET /api/orders/:id.
	stuckOrders := s.countStuckOrders(ctx)

	// Fetch /api/eval/metrics (poll up to 5s for active_sse_streams to settle to 0).
	metricsSnap, mErr := s.fetchSettledMetrics(ctx, 5*time.Second)
	if mErr != nil {
		fmt.Printf("Warning: could not fetch /api/eval/metrics: %v\n", mErr)
	}

	// Print scorecard and latencies.
	p50, p95, p99 := s.latencyPercentiles()
	pollCount, pollP50, pollP95, pollP99 := s.bucketPercentiles("poll")
	writeCount, writeP50, writeP95, writeP99 := s.bucketPercentiles("write")
	supCount, supP50, supP95, supP99 := s.bucketPercentiles("support")
	fmt.Println("\n=== TOMATO CHAOS SIMULATOR REPORT ===")
	fmt.Printf("Elapsed:               %s\n", time.Since(startTime).Round(time.Millisecond))
	fmt.Printf("Total HTTP requests:   %d\n", s.totalHTTPRequests.Load())
	fmt.Printf("Latency p50/p95/p99:   %s / %s / %s\n", p50.Round(time.Millisecond), p95.Round(time.Millisecond), p99.Round(time.Millisecond))
	if pollCount > 0 {
		fmt.Printf("  poll    p50/p95/p99: %s / %s / %s (n=%d)\n", pollP50.Round(time.Millisecond), pollP95.Round(time.Millisecond), pollP99.Round(time.Millisecond), pollCount)
	}
	if writeCount > 0 {
		fmt.Printf("  write   p50/p95/p99: %s / %s / %s (n=%d)\n", writeP50.Round(time.Millisecond), writeP95.Round(time.Millisecond), writeP99.Round(time.Millisecond), writeCount)
	}
	if supCount > 0 {
		fmt.Printf("  support p50/p95/p99: %s / %s / %s (n=%d)\n", supP50.Round(time.Millisecond), supP95.Round(time.Millisecond), supP99.Round(time.Millisecond), supCount)
	}
	fmt.Printf("Location pings sent:   %d (active riders: %d, silent riders: %d)\n", s.locationPingsSent.Load(), activeRiders, len(s.actors.Riders)-activeRiders)
	fmt.Printf("double_assignments:    %d\n", s.doubleAssignments.Load())
	fmt.Printf("capacity_violations:   %d\n", s.capacityViolations.Load())
	fmt.Printf("orders_created_failed: %d\n", s.ordersCreatedFailed.Load())
	fmt.Printf("stuck_orders:          %d\n", stuckOrders)
	fmt.Printf("http_5xx:              %d\n", s.http5xx.Load())
	fmt.Printf("sse_location_ticks:    %d\n", s.sseLocationTicks.Load())
	fmt.Printf("forged_webhooks_401:   %d/%d\n", s.forged401.Load(), s.forgedTotal.Load())
	fmt.Printf("stale_webhooks_401:    %d/%d\n", s.stale401.Load(), s.staleTotal.Load())
	fmt.Printf("late_accepts_409:      %d/%d\n", s.lateAccept409.Load(), s.lateAcceptTotal.Load())
	fmt.Printf("duplicate_webhooks_ok: %d/%d\n", s.duplicateWebhookOK.Load(), s.duplicateWebhookTotal.Load())
	fmt.Printf("support_queries_ok:    %d/%d\n", s.supportOK.Load(), s.supportTotal.Load())
	fmt.Printf("eval_metrics:          offers_created=%d offers_expired=%d accept_409_expired=%d accept_409_assigned=%d accept_409_capacity=%d support_fallback=%d active_sse=%d idle_http=%d goroutines=%d\n",
		metricsSnap.OffersCreated, metricsSnap.OffersExpired, metricsSnap.Accept409Expired,
		metricsSnap.Accept409Assigned, metricsSnap.Accept409Capacity, metricsSnap.SupportFallbackCount,
		metricsSnap.ActiveSSEStreams, metricsSnap.IdleHTTPConns, metricsSnap.Goroutines)
	fmt.Println("========================================")

	if s.databaseURL != "" {
		if sqlErr := verifyDirectSQLInvariants(ctx, s.databaseURL); sqlErr != nil {
			return fmt.Errorf("direct SQL invariant check failed: %w", sqlErr)
		}
	}

	// Hard exit-gate assertions.
	if err := s.checkExitGate(numOrders, stuckOrders, metricsSnap, mErr); err != nil {
		return err
	}
	fmt.Println("[SIM PASS] All chaos invariants verified.")
	return nil
}

func (s *simulator) seedActors(ctx context.Context, riders, rests, custs int) error {
	code, raw, err := s.doJSON(ctx, http.MethodPost, "/api/eval/actors", "", nil, map[string]any{
		"riders":         riders,
		"restaurants":    rests,
		"customers":      custs,
		"rider_capacity": 2,
		"near":           map[string]float64{"lat": 12.9716, "lng": 77.5946},
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated {
		return fmt.Errorf("unexpected status %d: %s", code, string(raw))
	}
	return json.Unmarshal(raw, &s.actors)
}
