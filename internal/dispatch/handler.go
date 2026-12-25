package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

type Handler struct {
	pool        *pgxpool.Pool
	rdb         *redis.Client
	authSvc     *auth.Service
	locator     domain.RiderLocator
	pub         domain.EventPublisher
	metrics     *telemetry.Metrics
	logger      *slog.Logger
	riverClient *river.Client[pgx.Tx]
}

func NewHandler(
	pool *pgxpool.Pool,
	rdb *redis.Client,
	authSvc *auth.Service,
	locator domain.RiderLocator,
	pub domain.EventPublisher,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		pool:    pool,
		rdb:     rdb,
		authSvc: authSvc,
		locator: locator,
		pub:     pub,
		metrics: metrics,
		logger:  logger,
	}
}

func (h *Handler) SetRiverClient(c *river.Client[pgx.Tx]) {
	h.riverClient = c
}

type RiderOffer struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

type listOffersInput struct {
	RiderID       string `path:"id"`
	Authorization string `header:"Authorization"`
}

type listOffersOutput struct {
	Body struct {
		Offers []RiderOffer `json:"offers"`
	}
}

func (h *Handler) Register(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "list-rider-offers",
		Method:      http.MethodGet,
		Path:        "/api/riders/{id}/offers",
		Summary:     "List active pending dispatch offers for a rider",
		Tags:        []string{"Dispatch"},
	}, h.listOffers)
}

func (h *Handler) listOffers(ctx context.Context, in *listOffersInput) (*listOffersOutput, error) {
	claims, riderID, err := h.authorizeRider(in.Authorization, in.RiderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, err)
	}
	_ = claims

	rows, err := h.pool.Query(ctx, `
		SELECT id, order_id
		FROM dispatch_offers
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > clock_timestamp()
		ORDER BY created_at ASC
	`, riderID)
	if err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("query rider offers: %w", err))
	}
	defer rows.Close()

	offers := make([]RiderOffer, 0)
	for rows.Next() {
		var offerID, orderID uuid.UUID
		if scanErr := rows.Scan(&offerID, &orderID); scanErr != nil {
			return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("scan rider offer: %w", scanErr))
		}
		offers = append(offers, RiderOffer{
			OfferID: offerID.String(),
			OrderID: orderID.String(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, httpapi.ToHumaError(ctx, h.logger, fmt.Errorf("iterate rider offers: %w", err))
	}

	out := &listOffersOutput{}
	out.Body.Offers = offers
	return out, nil
}

func (h *Handler) authorizeRider(authHeader, rawRiderID string) (auth.Claims, uuid.UUID, error) {
	token := ""
	const prefix = "Bearer "
	if len(authHeader) > len(prefix) && strings.EqualFold(authHeader[:len(prefix)], prefix) {
		token = strings.TrimSpace(authHeader[len(prefix):])
	}
	claims, err := h.authSvc.VerifyToken(token)
	if err != nil {
		return auth.Claims{}, uuid.Nil, err
	}
	if err := auth.RequireRole(claims, domain.RoleRider, domain.RoleAdmin); err != nil {
		return auth.Claims{}, uuid.Nil, err
	}
	riderID, err := uuid.Parse(rawRiderID)
	if err != nil {
		return auth.Claims{}, uuid.Nil, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeValidationError, "invalid rider id")
	}
	if claims.Role == domain.RoleRider && claims.ActorID != riderID {
		return auth.Claims{}, uuid.Nil, domain.NewAppError(http.StatusForbidden, domain.ErrCodeForbidden, "cannot access another rider's offers")
	}
	return claims, riderID, nil
}
