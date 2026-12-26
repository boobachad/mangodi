package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

func (s *simulator) doJSON(ctx context.Context, method, path, bearer string, headers map[string]string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case []byte:
			reader = bytes.NewReader(v)
		case string:
			reader = strings.NewReader(v)
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				return 0, nil, err
			}
			reader = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.baseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	t0 := time.Now()
	resp, err := s.client.Do(req)
	elapsed := time.Since(t0)
	s.totalHTTPRequests.Add(1)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if resp.StatusCode >= 500 {
		s.http5xx.Add(1)
	}

	bucket := classifyLatencyBucket(method, path)
	s.mu.Lock()
	s.latencies = append(s.latencies, elapsed)
	switch bucket {
	case "poll":
		s.pollLatencies = append(s.pollLatencies, elapsed)
	case "support":
		s.supportLatencies = append(s.supportLatencies, elapsed)
	default:
		s.writeLatencies = append(s.writeLatencies, elapsed)
	}
	s.mu.Unlock()
	return resp.StatusCode, respBody, nil
}

func classifyLatencyBucket(method, path string) string {
	cleanPath, _, _ := strings.Cut(path, "?")
	if method == http.MethodGet && strings.HasPrefix(cleanPath, "/api/riders/") && strings.HasSuffix(cleanPath, "/offers") {
		return "poll"
	}
	if method == http.MethodPost && cleanPath == "/api/support/ask" {
		return "support"
	}
	return "write"
}

func (s *simulator) latencyPercentiles() (time.Duration, time.Duration, time.Duration) {
	s.mu.Lock()
	cp := make([]time.Duration, len(s.latencies))
	copy(cp, s.latencies)
	s.mu.Unlock()
	return slicePercentiles(cp)
}

func (s *simulator) bucketPercentiles(bucket string) (int, time.Duration, time.Duration, time.Duration) {
	s.mu.Lock()
	var src []time.Duration
	switch bucket {
	case "poll":
		src = s.pollLatencies
	case "support":
		src = s.supportLatencies
	default:
		src = s.writeLatencies
	}
	cp := make([]time.Duration, len(src))
	copy(cp, src)
	s.mu.Unlock()
	p50, p95, p99 := slicePercentiles(cp)
	return len(cp), p50, p95, p99
}

func newSimulatorHTTPClient(timeout time.Duration) *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	var tr *http.Transport
	if ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.MaxIdleConns = 200
	tr.MaxIdleConnsPerHost = 100
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}
}

func slicePercentiles(cp []time.Duration) (time.Duration, time.Duration, time.Duration) {
	if len(cp) == 0 {
		return 0, 0, 0
	}
	slices.Sort(cp)
	pct := func(p float64) time.Duration {
		idx := int(float64(len(cp)-1) * p)
		return cp[idx]
	}
	return pct(0.50), pct(0.95), pct(0.99)
}
