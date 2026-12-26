package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type Handler struct {
	pool      *pgxpool.Pool
	authSvc   *auth.Service
	locator   domain.RiderLocator
	providers []ChatClient
	breaker   *CircuitBreaker
	metrics   *telemetry.Metrics
	logger    *slog.Logger
	uuidRe    *regexp.Regexp
}

func NewHandler(
	pool *pgxpool.Pool,
	authSvc *auth.Service,
	locator domain.RiderLocator,
	providers []ChatClient,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		pool:      pool,
		authSvc:   authSvc,
		locator:   locator,
		providers: providers,
		breaker:   NewCircuitBreaker(defaultCircuitOpenDuration),
		metrics:   metrics,
		logger:    logger,
		uuidRe:    regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`),
	}
}

type askSupportInput struct {
	Authorization string `header:"Authorization"`
	RawBody       []byte
}

type askSupportOutput struct {
	Body struct {
		OrderID     string   `json:"order_id"`
		Status      string   `json:"status"`
		DelayReason string   `json:"delay_reason"`
		ETASeconds  int      `json:"eta_seconds"`
		Answer      string   `json:"answer"`
		Provider    string   `json:"provider"`
		Evidence    []string `json:"evidence"`
	}
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "support-ask",
		Method:      http.MethodPost,
		Path:        "/api/support/ask",
		Summary:     "Grounded order support query",
		Tags:        []string{"Support"},
	}, h.handleAsk)
}

func (h *Handler) handleAsk(ctx context.Context, in *askSupportInput) (*askSupportOutput, error) {
	claims, err := h.authenticate(in.Authorization)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	rawOrderID, question, err := parseAskBody(in.RawBody)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	orderID, err := h.resolveOrderID(ctx, claims, rawOrderID, question)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	var owners orderOwners
	if err := h.pool.QueryRow(ctx, `SELECT customer_id, rider_id FROM orders WHERE id = $1`, orderID).Scan(&owners.customerID, &owners.riderID); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	if !isAuthorizedForOrder(claims, owners) {
		return nil, httpapi.ToHumaError(ctx, h.logger, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "forbidden"))
	}
	out := &askSupportOutput{}
	out.Body.OrderID = orderID.String()
	return out, nil
}

func (h *Handler) authenticate(authHeader string) (auth.Claims, error) {
	token := ""
	const prefix = "Bearer "
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	claims, err := h.authSvc.VerifyToken(token)
	if err != nil {
		return auth.Claims{}, err
	}
	if err := auth.RequireRole(claims, domain.RoleCustomer, domain.RoleRestaurant, domain.RoleRider, domain.RoleAdmin); err != nil {
		return auth.Claims{}, err
	}
	return claims, nil
}

const maxSupportQuestionBytes = 1024

func parseAskBody(raw []byte) (string, string, error) {
	var body struct {
		OrderID  string `json:"order_id"`
		Question string `json:"question"`
		Message  string `json:"message"`
		Query    string `json:"query"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&body); err != nil {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid JSON request body")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid trailing JSON in request body")
	}
	question := strings.TrimSpace(body.Question)
	if question == "" {
		question = strings.TrimSpace(body.Message)
	}
	if question == "" {
		question = strings.TrimSpace(body.Query)
	}
	if question == "" {
		return "", "", domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "question is required")
	}
	if len(question) > maxSupportQuestionBytes {
		return "", "", domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "question exceeds maximum length of 1024 bytes")
	}
	return strings.TrimSpace(body.OrderID), question, nil
}

func (h *Handler) resolveOrderID(ctx context.Context, claims auth.Claims, rawOrderID, question string) (uuid.UUID, error) {
	if rawOrderID != "" {
		id, err := uuid.Parse(rawOrderID)
		if err != nil {
			return uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid order_id")
		}
		return id, nil
	}

	if match := h.uuidRe.FindString(question); match != "" {
		if id, err := uuid.Parse(match); err == nil {
			return id, nil
		}
	}

	if claims.Role == domain.RoleCustomer {
		var recentID uuid.UUID
		err := h.pool.QueryRow(ctx, `
			SELECT id
			FROM orders
			WHERE customer_id = $1
			ORDER BY created_at DESC
			LIMIT 1
		`, claims.ActorID).Scan(&recentID)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, domain.NewAppError(http.StatusNotFound, domain.ErrCodeNotFound, "no recent order found for customer")
		}
		if err != nil {
			return uuid.Nil, fmt.Errorf("query customer recent order: %w", err)
		}
		return recentID, nil
	}

	return uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "order_id is required")
}

type orderOwners struct {
	customerID   uuid.UUID
	restaurantID uuid.UUID
	riderID      *uuid.UUID
}

func isAuthorizedForOrder(claims auth.Claims, owners orderOwners) bool {
	switch claims.Role {
	case domain.RoleAdmin:
		return true
	case domain.RoleCustomer:
		return claims.ActorID == owners.customerID
	case domain.RoleRestaurant:
		return claims.ActorID == owners.restaurantID
	case domain.RoleRider:
		return owners.riderID != nil && claims.ActorID == *owners.riderID
	default:
		return false
	}
}
