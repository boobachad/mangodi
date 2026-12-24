package tracking

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/danielgtaylor/huma/v2/sse"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/boobachad/mangodi/internal/auth"
	"github.com/boobachad/mangodi/internal/domain"
	"github.com/boobachad/mangodi/internal/httpapi"
	"github.com/boobachad/mangodi/internal/telemetry"
)

const (
	defaultHeartbeatInterval  = 15 * time.Second
	defaultStaleRiderInterval = 60 * time.Second
)

type Deps struct {
	Pool               *pgxpool.Pool
	Store              OrderStore
	Subscriber         Subscriber
	RiderLocator       domain.RiderLocator
	Auth               *auth.Service
	Metrics            *telemetry.Metrics
	Logger             *slog.Logger
	ShutdownCtx        context.Context
	HeartbeatInterval  time.Duration
	StaleRiderInterval time.Duration
}

type Handler struct {
	deps  Deps
	store OrderStore
}

func NewHandler(deps Deps) *Handler {
	if deps.HeartbeatInterval <= 0 {
		deps.HeartbeatInterval = defaultHeartbeatInterval
	}
	if deps.StaleRiderInterval <= 0 {
		deps.StaleRiderInterval = defaultStaleRiderInterval
	}
	if deps.ShutdownCtx == nil {
		deps.ShutdownCtx = context.Background()
	}
	store := deps.Store
	if store == nil && deps.Pool != nil {
		store = NewPGOrderStore(deps.Pool)
	}
	return &Handler{
		deps:  deps,
		store: store,
	}
}

type TrackInput struct {
	ID          string `path:"id"`
	LastEventID string `header:"Last-Event-ID"`
}

type FrameBody struct {
	Kind          domain.TrackEventKind `json:"kind"`
	OrderSeq      int                   `json:"order_seq"`
	OrderID       uuid.UUID             `json:"order_id"`
	Status        domain.OrderStatus    `json:"status"`
	RiderLocation *domain.Coords        `json:"rider_location"`
	ETASeconds    int                   `json:"eta_seconds"`
	EventType     string                `json:"event_type,omitempty"`
	OccurredAt    time.Time             `json:"occurred_at"`
}

type SnapshotFrame FrameBody

type StateEventFrame FrameBody

type LocationTickFrame FrameBody

type ctxKeySnapshot struct{}

type streamState struct {
	snap        OrderSnapshot
	lastSentSeq int
	hasLiveLoc  bool
}

func (h *Handler) Register(api huma.API) {
	sse.Register(api, huma.Operation{
		OperationID: "track-order-sse",
		Method:      http.MethodGet,
		Path:        "/api/orders/{id}/track",
		Summary:     "Stream live order status and rider location updates via SSE",
		Tags:        []string{"Tracking"},
		Middlewares: huma.Middlewares{h.preStreamMiddleware},
	}, map[string]any{
		string(domain.TrackEventKindSnapshot):     SnapshotFrame{},
		string(domain.TrackEventKindStateEvent):   StateEventFrame{},
		string(domain.TrackEventKindLocationTick): LocationTickFrame{},
	}, h.handleTrackStream)
}

func (h *Handler) preStreamMiddleware(ctx huma.Context, next func(huma.Context)) {
	r, w := humachi.Unwrap(ctx)

	claims, err := h.authenticateSSE(r)
	if err != nil {
		httpapi.WriteError(w, http.StatusUnauthorized, domain.ErrCodeUnauthorized, "unauthorized")
		return
	}

	orderID, err := uuid.Parse(ctx.Param("id"))
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid order id")
		return
	}

	snap, err := h.store.LoadOrderSnapshot(r.Context(), orderID)
	if err != nil {
		writePreStreamError(w, err)
		return
	}

	if !canTrackOrder(claims, snap) {
		httpapi.WriteError(w, http.StatusForbidden, domain.ErrCodeForbidden, "forbidden")
		return
	}

	// Clear write deadline and disable proxy buffering before starting the SSE stream.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")

	ctx = huma.WithValue(ctx, ctxKeySnapshot{}, snap)
	next(ctx)
}

func (h *Handler) authenticateSSE(r *http.Request) (auth.Claims, error) {
	if claims, ok := auth.ClaimsFromContext(r.Context()); ok {
		return claims, nil
	}
	return httpapi.AuthenticateRequest(r, h.deps.Auth, true)
}

func writePreStreamError(w http.ResponseWriter, err error) {
	if appErr, ok := domain.AsAppError(err); ok && appErr.Status < http.StatusInternalServerError {
		httpapi.WriteError(w, appErr.Status, appErr.Code, appErr.Message, appErr.Details...)
		return
	}
	httpapi.WriteError(w, http.StatusInternalServerError, domain.ErrCodeInternalError, "internal server error")
}

func canTrackOrder(claims auth.Claims, snap OrderSnapshot) bool {
	switch claims.Role {
	case domain.RoleAdmin:
		return true
	case domain.RoleCustomer:
		return claims.ActorID == snap.CustomerID
	case domain.RoleRestaurant:
		return claims.ActorID == snap.RestaurantID
	case domain.RoleRider:
		return snap.RiderID != nil && claims.ActorID == *snap.RiderID
	default:
		return false
	}
}

func isActiveTrackingStatus(status domain.OrderStatus) bool {
	return status == domain.OrderStatusReady || status == domain.OrderStatusPickedUp
}

func (h *Handler) handleTrackStream(ctx context.Context, _ *TrackInput, send sse.Sender) {
	if h.deps.Metrics != nil {
		h.deps.Metrics.ActiveSSEStreams.Add(1)
		defer h.deps.Metrics.ActiveSSEStreams.Add(-1)
	}

	snap, ok := ctx.Value(ctxKeySnapshot{}).(OrderSnapshot)
	if !ok {
		return
	}

	sub, err := h.deps.Subscriber.Subscribe(ctx, domain.OrderTrackChannel(snap.ID))
	if err != nil {
		return
	}
	defer func() { _ = sub.Close() }()

	state, ok := h.sendInitialFrames(ctx, snap, send)
	if !ok {
		return
	}

	h.streamLoop(ctx, sub, state, send)
}

func (h *Handler) sendInitialFrames(ctx context.Context, snap OrderSnapshot, send sse.Sender) (streamState, bool) {
	// Reload snapshot after subscribe so no state_event is lost in the gap.
	fresh, err := h.store.LoadOrderSnapshot(ctx, snap.ID)
	if err != nil {
		return streamState{}, false
	}
	snap = fresh

	riderLoc := h.fetchRiderLocation(ctx, snap.Status, snap.RiderID)
	eta := computeSnapshotETA(snap, riderLoc)

	frame := SnapshotFrame{
		Kind:          domain.TrackEventKindSnapshot,
		OrderSeq:      snap.EventSeq,
		OrderID:       snap.ID,
		Status:        snap.Status,
		RiderLocation: riderLoc,
		ETASeconds:    eta,
		EventType:     "SNAPSHOT",
		OccurredAt:    time.Now().UTC(),
	}
	if err := send(sse.Message{
		IDString: strconv.Itoa(snap.EventSeq),
		Data:     frame,
	}); err != nil {
		return streamState{}, false
	}
	return streamState{snap: snap, lastSentSeq: snap.EventSeq, hasLiveLoc: riderLoc != nil}, true
}

func (h *Handler) streamLoop(ctx context.Context, sub Subscription, state streamState, send sse.Sender) {
	heartbeat := time.NewTimer(h.deps.HeartbeatInterval)
	defer heartbeat.Stop()

	msgCh := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.deps.ShutdownCtx.Done():
			return
		case <-heartbeat.C:
			if err := send.Comment("ping"); err != nil {
				return
			}
			heartbeat.Reset(h.deps.HeartbeatInterval)
		case payload, ok := <-msgCh:
			if !ok {
				return
			}
			if !h.handlePubSubMessage(payload, &state, send) {
				return
			}
		}
	}
}

func (h *Handler) handlePubSubMessage(payload string, state *streamState, send sse.Sender) bool {
	var ev domain.TrackEvent
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		return true
	}
	if !isActiveTrackingStatus(ev.Status) {
		ev.RiderLocation = nil
	}
	if ev.Kind == domain.TrackEventKindStateEvent && ev.OrderSeq <= state.lastSentSeq {
		return true
	}
	nextSeq, sendErr := dispatchSSEEvent(ev, state.lastSentSeq, send)
	if sendErr != nil {
		return false
	}
	state.lastSentSeq = nextSeq
	state.snap.Status = ev.Status
	return true
}

func dispatchSSEEvent(ev domain.TrackEvent, lastSentSeq int, send sse.Sender) (int, error) {
	switch ev.Kind {
	case domain.TrackEventKindStateEvent:
		if ev.OrderSeq <= lastSentSeq {
			return lastSentSeq, nil
		}
		frame := StateEventFrame(ev)
		if err := send(sse.Message{
			IDString: strconv.Itoa(ev.OrderSeq),
			Data:     frame,
		}); err != nil {
			return lastSentSeq, err
		}
		return ev.OrderSeq, nil
	case domain.TrackEventKindLocationTick:
		// Never dedup location_tick by order_seq and never emit an SSE id: field.
		frame := LocationTickFrame(ev)
		if err := send(sse.Message{Data: frame}); err != nil {
			return lastSentSeq, err
		}
		return lastSentSeq, nil
	case domain.TrackEventKindSnapshot:
		frame := SnapshotFrame(ev)
		if err := send(sse.Message{
			IDString: strconv.Itoa(ev.OrderSeq),
			Data:     frame,
		}); err != nil {
			return lastSentSeq, err
		}
		return max(lastSentSeq, ev.OrderSeq), nil
	default:
		return lastSentSeq, nil
	}
}

func (h *Handler) fetchRiderLocation(ctx context.Context, status domain.OrderStatus, riderID *uuid.UUID) *domain.Coords {
	if !isActiveTrackingStatus(status) || riderID == nil || h.deps.RiderLocator == nil {
		return nil
	}
	loc, err := h.deps.RiderLocator.GetRiderLocation(ctx, *riderID)
	if err != nil {
		return nil
	}
	return loc
}

func computeSnapshotETA(snap OrderSnapshot, riderLoc *domain.Coords) int {
	remaining := domain.RemainingPrepSeconds(snap.Status, snap.AvgPrepSeconds, snap.CreatedAt, time.Now())
	return domain.CalculateETA(domain.ETAInput{
		Status:               snap.Status,
		HasRider:             snap.RiderID != nil,
		RemainingPrepSeconds: remaining,
		Restaurant:           snap.RestCoords,
		Dropoff:              snap.Dropoff,
		Rider:                riderLoc,
	})
}
