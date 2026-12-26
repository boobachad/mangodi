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
	_ = drainTimeout
	_, _, _, _ = s.webhookSecret, s.databaseURL, s.seed, s.runID
	startTime := time.Now()
	status, _, err := s.doJSON(ctx, http.MethodGet, "/healthz", "", nil, nil)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("healthz failed: status=%d err=%w", status, err)
	}
	if err := s.seedActors(ctx, numRiders, numRests, numCusts); err != nil {
		return err
	}

	activeRiders := int(float64(len(s.actors.Riders)) * 0.9)
	if activeRiders < 1 {
		activeRiders = len(s.actors.Riders)
	}
	bgCtx, bgCancel := context.WithCancel(ctx)
	defer bgCancel()

	var bgWG sync.WaitGroup
	bgWG.Go(func() {
		s.runLocationStreamer(bgCtx, activeRiders)
	})
	bgWG.Go(func() {
		s.runProgressReporter(bgCtx, startTime, numOrders, duration)
	})

	var lateWG sync.WaitGroup
	var deliveryWG sync.WaitGroup
	for i := range activeRiders {
		idx := i
		bgWG.Go(func() {
			s.runRiderPoller(ctx, bgCtx, idx, &lateWG, &deliveryWG)
		})
	}

	var orderWG sync.WaitGroup
	var sseWG sync.WaitGroup
	interval := duration / time.Duration(max(numOrders, 1))
	for i := range numOrders {
		idx := i
		orderWG.Go(func() {
			s.fireOrder(ctx, bgCtx, idx, &sseWG)
		})
		if i+1 < numOrders && interval > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
		}
	}
	orderWG.Wait()
	bgCancel()
	sseWG.Wait()
	lateWG.Wait()
	deliveryWG.Wait()
	bgWG.Wait()
	_, _, _ = s.latencyPercentiles()
	_, _, _, _ = s.bucketPercentiles("write")
	_ = s.http5xx.Load() + s.totalHTTPRequests.Load()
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
