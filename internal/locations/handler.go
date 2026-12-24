package locations

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
)

const (
	unixMillisThreshold    = 1_000_000_000_000
	maxLocationBodyBytes   = 64 << 10
	maxFutureTimestampSkew = 60 * time.Second
)

type Handler struct {
	svc    *Service
	auth   *auth.Service
	logger *slog.Logger
}

func NewHandler(svc *Service, authSvc *auth.Service, logger *slog.Logger) *Handler {
	return &Handler{
		svc:    svc,
		auth:   authSvc,
		logger: logger,
	}
}

type UpdateLocationInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
	RawBody       []byte
}

type UpdateLocationOutput struct {
	Body struct {
		Accepted bool      `json:"accepted"`
		RiderID  uuid.UUID `json:"rider_id"`
	}
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:  "update-rider-location",
		Method:       http.MethodPost,
		Path:         "/api/riders/{id}/location",
		Summary:      "Ingest rider GPS ping into Redis GEO",
		Tags:         []string{"Locations"},
		MaxBodyBytes: maxLocationBodyBytes,
	}, h.handleUpdateLocation)
	if pathItem := api.OpenAPI().Paths["/api/riders/{id}/location"]; pathItem != nil && pathItem.Post != nil {
		pathItem.Post.RequestBody = updateLocationRequestBody()
	}
}

func (h *Handler) handleUpdateLocation(ctx context.Context, input *UpdateLocationInput) (*UpdateLocationOutput, error) {
	claims, err := h.authenticate(ctx, input.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	riderID, err := uuid.Parse(input.ID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid rider id"))
	}

	if claims.Role != domain.RoleAdmin && (claims.Role != domain.RoleRider || claims.ActorID != riderID) {
		return nil, httpapi.ToHumaError(ctx, h.logger, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "rider can only update own location"))
	}

	coords, hasTS, tsMillis, err := parseLocationPayload(input.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	accepted, err := h.svc.IngestLocation(ctx, riderID, coords, hasTS, tsMillis)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}

	out := &UpdateLocationOutput{}
	out.Body.Accepted = accepted
	out.Body.RiderID = riderID
	return out, nil
}

func (h *Handler) authenticate(ctx context.Context, authHeader string) (auth.Claims, error) {
	if claims, ok := auth.ClaimsFromContext(ctx); ok {
		return claims, nil
	}
	const prefix = "Bearer "
	token := ""
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	return h.auth.VerifyToken(token)
}

func parseLocationPayload(raw []byte) (domain.Coords, bool, int64, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var payload struct {
		Lat       *float64 `json:"lat"`
		Lng       *float64 `json:"lng"`
		Timestamp any      `json:"timestamp"`
	}
	if err := dec.Decode(&payload); err != nil {
		return domain.Coords{}, false, 0, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid location JSON body")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return domain.Coords{}, false, 0, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "unexpected trailing JSON data")
	}
	if payload.Lat == nil || payload.Lng == nil || !validGeoCoords(*payload.Lat, *payload.Lng) {
		return domain.Coords{}, false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "valid lat (-85.05112878..85.05112878) and lng (-180..180) are required")
	}

	hasTS, tsMillis, err := parseFlexibleTimestamp(payload.Timestamp)
	if err != nil {
		return domain.Coords{}, false, 0, err
	}
	if hasTS && tsMillis > time.Now().Add(maxFutureTimestampSkew).UnixMilli() {
		return domain.Coords{}, false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "timestamp cannot be more than 60s in the future")
	}
	return domain.Coords{Lat: *payload.Lat, Lng: *payload.Lng}, hasTS, tsMillis, nil
}

func parseFlexibleTimestamp(raw any) (bool, int64, error) {
	if raw == nil {
		return false, 0, nil
	}
	switch v := raw.(type) {
	case json.Number:
		return parseNumericTimestamp(v)
	case string:
		return parseStringTimestamp(v)
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid timestamp")
		}
		return true, normalizeUnixToMillis(v), nil
	default:
		return false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "timestamp must be unix seconds, unix ms, or RFC3339 string")
	}
}

func parseNumericTimestamp(num json.Number) (bool, int64, error) {
	if i, err := num.Int64(); err == nil {
		if i < 0 {
			return false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "timestamp must be non-negative")
		}
		if i < unixMillisThreshold {
			return true, i * 1000, nil
		}
		return true, i, nil
	}
	f, err := num.Float64()
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid numeric timestamp")
	}
	return true, normalizeUnixToMillis(f), nil
}

func parseStringTimestamp(s string) (bool, int64, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false, 0, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return true, t.UnixMilli(), nil
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return true, t.UnixMilli(), nil
	}
	return false, 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "timestamp string must be RFC3339")
}

func normalizeUnixToMillis(v float64) int64 {
	if v < unixMillisThreshold {
		return int64(math.Round(v * 1000.0))
	}
	return int64(math.Round(v))
}

func updateLocationRequestBody() *huma.RequestBody {
	return &huma.RequestBody{
		Required: true,
		Content: map[string]*huma.MediaType{
			"application/json": {
				Schema: &huma.Schema{
					Type: huma.TypeObject,
					Properties: map[string]*huma.Schema{
						"lat":       {Type: huma.TypeNumber},
						"lng":       {Type: huma.TypeNumber},
						"timestamp": {Description: "Optional unix seconds, unix ms, or RFC3339 string"},
					},
					Required: []string{"lat", "lng"},
				},
			},
		},
	}
}
