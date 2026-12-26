package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

func (s *simulator) runLocationStreamer(ctx context.Context, activeRiders int) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	step := 0
	sendBatch := func() {
		var wg sync.WaitGroup
		sem := make(chan struct{}, 20)
		for i := range activeRiders {
			r := s.actors.Riders[i]
			lat := 12.9716 + float64((i%10)-5)*0.001 + float64(step%5)*0.0002
			lng := 77.5946 + float64((i/10)-5)*0.001 + float64(step%5)*0.0002
			wg.Add(1)
			sem <- struct{}{}
			go func(rider seededRider, la, ln float64) {
				defer wg.Done()
				defer func() { <-sem }()
				code, _, _ := s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/riders/%s/location", rider.ID), rider.Token, nil, map[string]any{
					"lat":       la,
					"lng":       ln,
					"timestamp": time.Now().UnixMilli(),
				})
				if code == http.StatusOK {
					s.locationPingsSent.Add(1)
				}
			}(r, lat, lng)
		}
		wg.Wait()
		step++
	}

	sendBatch()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sendBatch()
		}
	}
}

func (s *simulator) runProgressReporter(ctx context.Context, startTime time.Time, numOrders int, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			created := len(s.ordersByID)
			delivered := len(s.completedOrders)
			s.mu.Unlock()
			_, _ = fmt.Fprintf(
				os.Stderr,
				"[progress %s] created=%d/%d delivered=%d reqs=%d pings=%d 5xx=%d\n",
				time.Since(startTime).Round(time.Second),
				created, numOrders, delivered,
				s.totalHTTPRequests.Load(),
				s.locationPingsSent.Load(),
				s.http5xx.Load(),
			)
		}
	}
}

func (s *simulator) runRiderPoller(runCtx, pollCtx context.Context, riderIdx int, lateWG, deliveryWG *sync.WaitGroup) {
	rider := s.actors.Riders[riderIdx]
	// Stagger initial poll to avoid thundering herd.
	time.Sleep(time.Duration(riderIdx*7) * time.Millisecond)

	ticker := time.NewTicker(600 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-pollCtx.Done():
			return
		case <-ticker.C:
			code, raw, err := s.doJSON(pollCtx, http.MethodGet, fmt.Sprintf("/api/riders/%s/offers", rider.ID), rider.Token, nil, nil)
			if err != nil || code != http.StatusOK {
				continue
			}
			var resp struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			if json.Unmarshal(raw, &resp) != nil || len(resp.Offers) == 0 {
				continue
			}
			for _, off := range resp.Offers {
				s.handleRiderOffer(runCtx, rider, off.OfferID, off.OrderID, lateWG, deliveryWG)
			}
		}
	}
}

func (s *simulator) handleRiderOffer(ctx context.Context, rider seededRider, offerID, orderID string, lateWG, deliveryWG *sync.WaitGroup) {
	s.mu.Lock()
	rec := s.ordersByID[orderID]
	if rec == nil {
		s.mu.Unlock()
		return
	}
	// Skip offers intentionally left to expire for the t+31s late-accept check.
	if s.ignoredOfferIDs[offerID] {
		s.mu.Unlock()
		return
	}
	// Intentional t+31s late accept test: ignore first offer for this order and attempt accept at t+31s.
	if rec.WantLate && !s.lateOfferTriggered[orderID] {
		s.lateOfferTriggered[orderID] = true
		s.ignoredOfferIDs[offerID] = true
		s.mu.Unlock()
		lateWG.Add(1)
		go func(r seededRider, offID string) {
			defer lateWG.Done()
			timer := time.NewTimer(31 * time.Second)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return
			}
			s.lateAcceptTotal.Add(1)
			c, _, _ := s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", r.ID, offID), r.Token, nil, nil)
			if c == http.StatusConflict {
				s.lateAccept409.Add(1)
			}
		}(rider, offerID)
		return
	}

	wantRace := rec.WantRace && !s.raceOfferTriggered[orderID]
	if wantRace {
		s.raceOfferTriggered[orderID] = true
	}
	wantSSE := rec.WantSSE
	s.mu.Unlock()

	s.maybeInjectForeignHijack(ctx, rider, offerID)
	accepted := s.acceptOffer(ctx, rider, offerID, wantRace)
	if !accepted {
		return
	}

	// Track assignment & capacity invariants.
	s.mu.Lock()
	if prev, exists := s.assignedRider[orderID]; exists && prev != "" {
		s.doubleAssignments.Add(1)
	}
	s.assignedRider[orderID] = rider.ID
	s.riderActiveCount[rider.ID]++
	if s.riderActiveCount[rider.ID] > rider.Capacity {
		s.capacityViolations.Add(1)
	}
	s.mu.Unlock()

	// Complete delivery asynchronously so rider can keep polling for batched 2nd order.
	deliveryWG.Add(1)
	go func(dctx context.Context, r seededRider, ordID string, keepOpenForSSE bool) {
		defer deliveryWG.Done()
		pickupDelay := 800 * time.Millisecond
		deliverDelay := 1200 * time.Millisecond
		if keepOpenForSSE {
			// Hold active assignment across at least one 5s GPS ping window so SSE receives location_tick.
			pickupDelay = 3 * time.Second
			deliverDelay = 4 * time.Second
		}
		time.Sleep(pickupDelay)
		_, _, _ = s.doJSON(dctx, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", ordID), r.Token, nil, map[string]string{"status": "PICKED_UP"})
		time.Sleep(deliverDelay)
		c, _, _ := s.doJSON(dctx, http.MethodPost, fmt.Sprintf("/api/orders/%s/status", ordID), r.Token, nil, map[string]string{"status": "DELIVERED"})
		if c == http.StatusOK {
			s.mu.Lock()
			s.riderActiveCount[r.ID]--
			s.completedOrders[ordID] = true
			s.mu.Unlock()
		}
	}(ctx, rider, orderID, wantSSE)
}

func (s *simulator) acceptOffer(ctx context.Context, rider seededRider, offerID string, wantRace bool) bool {
	if !wantRace {
		c, _, _ := s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", rider.ID, offerID), rider.Token, nil, nil)
		return c == http.StatusOK
	}

	const racers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins atomic.Int64
	for range racers {
		wg.Go(func() {
			<-start
			c, _, _ := s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", rider.ID, offerID), rider.Token, nil, nil)
			if c == http.StatusOK {
				wins.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	if wins.Load() > 1 {
		s.doubleAssignments.Add(wins.Load() - 1)
	}
	if wins.Load() == 1 {
		s.raceWinnersTotal.Add(1)
		return true
	}
	return false
}

func (s *simulator) maybeInjectForeignHijack(ctx context.Context, rider seededRider, offerID string) {
	if len(s.actors.Riders) < 2 || s.hijackAttempts.Add(1) > 5 {
		return
	}
	var other seededRider
	for _, cand := range s.actors.Riders {
		if cand.ID != rider.ID {
			other = cand
			break
		}
	}
	if other.ID == "" {
		return
	}
	s.hijackTotal.Add(1)
	c, _, _ := s.doJSON(ctx, http.MethodPost, fmt.Sprintf("/api/riders/%s/offers/%s/accept", other.ID, offerID), other.Token, nil, nil)
	if c == http.StatusForbidden {
		s.hijack403.Add(1)
	}
}
