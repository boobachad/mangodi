package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

func (s *simulator) listenSSE(ctx context.Context, orderID, token string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/api/orders/%s/track?token=%s", s.baseURL, orderID, token), nil)
	if err != nil {
		return
	}
	resp, err := s.sseClient.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		s.http5xx.Add(1)
		return
	}
	if resp.StatusCode != http.StatusOK {
		return
	}

	s.parseSSEStream(resp.Body)
}

func (s *simulator) parseSSEStream(r io.Reader) {
	scanner := bufio.NewScanner(r)
	var (
		curEvent     string
		seenAnyEvent bool
		lastRank     int
		sawDelivered bool
	)
	for scanner.Scan() {
		line := scanner.Text()
		if ev, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(ev)
			if !seenAnyEvent && curEvent != "snapshot" {
				s.sseWireViolations.Add(1)
			}
			seenAnyEvent = true
			if curEvent == "location_tick" {
				s.sseLocationTicks.Add(1)
			}
			continue
		}
		rawData, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		var frame struct {
			Status string `json:"status"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(rawData)), &frame) == nil && frame.Status != "" {
			rank := orderStatusRank(frame.Status)
			if rank < lastRank {
				s.sseWireViolations.Add(1)
			}
			lastRank = rank
			if frame.Status == "DELIVERED" {
				sawDelivered = true
			}
		}
	}
	if sawDelivered && scanner.Err() != nil {
		s.sseWireViolations.Add(1)
	}
}

func orderStatusRank(status string) int {
	switch status {
	case "PLACED":
		return 1
	case "ACCEPTED":
		return 2
	case "READY":
		return 3
	case "PICKED_UP":
		return 4
	case "DELIVERED", "CANCELLED":
		return 5
	default:
		return 0
	}
}
