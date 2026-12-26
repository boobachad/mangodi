package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (s *integrationStack) doJSONErr(ctx context.Context, method, path, bearer string, headers map[string]string, body any) (int, http.Header, []byte, error) {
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
				return 0, nil, nil, err
			}
			reader = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, s.httpSrv.URL+path, reader)
	if err != nil {
		return 0, nil, nil, err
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
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header.Clone(), respBody, nil
}

func (s *integrationStack) doJSON(t *testing.T, method, path, bearer string, headers map[string]string, body any) (int, http.Header, []byte) {
	t.Helper()
	code, hdr, raw, err := s.doJSONErr(t.Context(), method, path, bearer, headers, body)
	require.NoError(t, err)
	return code, hdr, raw
}

type seededActorsResp struct {
	Riders []struct {
		ID       uuid.UUID `json:"id"`
		Token    string    `json:"token"`
		Capacity int       `json:"capacity"`
	} `json:"riders"`
	Restaurants []struct {
		ID    uuid.UUID `json:"id"`
		Token string    `json:"token"`
	} `json:"restaurants"`
	Customers []struct {
		ID    uuid.UUID `json:"id"`
		Token string    `json:"token"`
	} `json:"customers"`
}

func (s *integrationStack) seedActors(t *testing.T, riders, restaurants, customers, capacity int, lat, lng float64) seededActorsResp {
	t.Helper()
	status, _, raw := s.doJSON(t, http.MethodPost, "/api/eval/actors", "", nil, map[string]any{
		"riders":         riders,
		"restaurants":    restaurants,
		"customers":      customers,
		"rider_capacity": capacity,
		"near":           map[string]float64{"lat": lat, "lng": lng},
	})
	require.Equal(t, http.StatusCreated, status, "seed actors failed: %s", string(raw))
	var out seededActorsResp
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

// signWebhook computes X-Signature independently in tests (never calling production helpers).
func signWebhook(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

type sseFrame struct {
	ID    string
	Event string
	Data  string
}

func readNextSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var frame sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return sseFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if frame.Data != "" || frame.Event != "" || frame.ID != "" {
				return frame, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if val, ok := strings.CutPrefix(line, "id:"); ok {
			frame.ID = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "event:"); ok {
			frame.Event = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "data:"); ok {
			if frame.Data != "" {
				frame.Data += "\n"
			}
			frame.Data += strings.TrimSpace(val)
		}
	}
}
