package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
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
	defaultSSEWriteTimeout    = 5 * time.Second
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

type (
	ctxKeySnapshot       struct{}
	ctxKeyRespController struct{}
	ctxKeySubscription   struct{}
)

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

	// WHATWG SSE §9.2: HTTP 204 tells EventSource clients to stop reconnecting after terminal events.
	if shouldReturnNoContent(snap, r.Header.Get("Last-Event-ID")) {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	subCtx, stopSub := withShutdownCancel(r.Context(), h.deps.ShutdownCtx)
	sub, err := h.deps.Subscriber.Subscribe(subCtx, domain.OrderTrackChannel(snap.ID))
	stopSub()
	if err != nil {
		if h.deps.Logger != nil {
			h.deps.Logger.WarnContext(r.Context(), "sse subscribe failed",
				slog.String("order_id", snap.ID.String()),
				slog.String("error", err.Error()),
			)
		}
		w.Header().Set("Cache-Control", "no-store")
		httpapi.WriteError(w, http.StatusServiceUnavailable, domain.ErrCodeServiceUnavailable, "tracking stream temporarily unavailable")
		return
	}
	defer func() { _ = sub.Close() }()

	// Clear write deadline and disable proxy buffering before starting the SSE stream.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")

	ctx = huma.WithValue(ctx, ctxKeySnapshot{}, snap)
	ctx = huma.WithValue(ctx, ctxKeyRespController{}, rc)
	ctx = huma.WithValue(ctx, ctxKeySubscription{}, sub)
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

func shouldReturnNoContent(snap OrderSnapshot, rawLastEventID string) bool {
	if !snap.Status.IsTerminal() {
		return false
	}
	trimmed := strings.TrimSpace(rawLastEventID)
	if trimmed == "" {
		return false
	}
	lastID, err := strconv.Atoi(trimmed)
	return err == nil && lastID >= snap.EventSeq
}

func isActiveTrackingStatus(status domain.OrderStatus) bool {
	return status == domain.OrderStatusReady || status == domain.OrderStatusPickedUp
}

func (h *Handler) handleTrackStream(ctx context.Context, input *TrackInput, send sse.Sender) {
	if h.deps.Metrics != nil {
		h.deps.Metrics.ActiveSSEStreams.Add(1)
		defer h.deps.Metrics.ActiveSSEStreams.Add(-1)
	}

	snap, ok := ctx.Value(ctxKeySnapshot{}).(OrderSnapshot)
	if !ok {
		return
	}

	sub, ok := ctx.Value(ctxKeySubscription{}).(Subscription)
	if !ok || sub == nil {
		return
	}
	rc, _ := ctx.Value(ctxKeyRespController{}).(*http.ResponseController)
	send = withWriteDeadline(rc, defaultSSEWriteTimeout, send)

	state, ok, terminal := h.sendInitialFrames(ctx, snap, input.LastEventID, send)
	if !ok || terminal {
		return
	}

	h.streamLoop(ctx, sub, state, send)
}

func (h *Handler) sendInitialFrames(ctx context.Context, snap OrderSnapshot, lastEventIDRaw string, send sse.Sender) (streamState, bool, bool) {
	// Reload snapshot after subscribe so no state_event is lost in the gap.
	loadCtx, stopLoad := withShutdownCancel(ctx, h.deps.ShutdownCtx)
	fresh, err := h.store.LoadOrderSnapshot(loadCtx, snap.ID)
	stopLoad()
	if err != nil {
		if h.deps.Logger != nil {
			h.deps.Logger.WarnContext(ctx, "sse post-subscribe snapshot reload failed",
				slog.String("order_id", snap.ID.String()),
				slog.String("error", err.Error()),
			)
		}
		return streamState{}, false, false
	}
	snap = fresh

	riderLoc := h.fetchRiderLocation(ctx, snap.Status, snap.RiderID)
	eta := computeSnapshotETA(snap, riderLoc)

	if lastID, missed, ok := h.resolveReplayEvents(ctx, snap, lastEventIDRaw); ok {
		lastSent, replayOK := h.replayMissedEvents(snap, lastID, missed, riderLoc, eta, send)
		return streamState{snap: snap, lastSentSeq: lastSent, hasLiveLoc: riderLoc != nil}, replayOK, snap.Status.IsTerminal()
	}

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
		return streamState{}, false, false
	}
	return streamState{snap: snap, lastSentSeq: snap.EventSeq, hasLiveLoc: riderLoc != nil}, true, snap.Status.IsTerminal()
}

func (h *Handler) resolveReplayEvents(ctx context.Context, snap OrderSnapshot, raw string) (int, []StoredEvent, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil, false
	}
	lastID, err := strconv.Atoi(trimmed)
	if err != nil || lastID < 0 || lastID > snap.EventSeq {
		return 0, nil, false
	}
	if lastID == snap.EventSeq {
		if lastID == 0 {
			return 0, nil, true
		}
		exists, exErr := h.store.EventExists(ctx, snap.ID, lastID)
		if exErr != nil || !exists {
			return 0, nil, false
		}
		return lastID, nil, true
	}
	missed, err := h.store.ListMissedEvents(ctx, snap.ID, lastID)
	if err != nil || len(missed) == 0 || missed[0].OrderSeq > lastID+1 {
		return 0, nil, false
	}
	return lastID, missed, true
}

func (h *Handler) replayMissedEvents(
	snap OrderSnapshot,
	lastID int,
	missed []StoredEvent,
	riderLoc *domain.Coords,
	eta int,
	send sse.Sender,
) (int, bool) {
	if len(missed) == 0 {
		// Immediate first-byte flush so EventSource.onopen never stalls behind proxies.
		if err := send.Comment("connected"); err != nil {
			return lastID, false
		}
		return lastID, true
	}

	lastSent := lastID
	for _, ev := range missed {
		evStatus := eventTypeToStatus(ev.EventType, snap.Status)
		evLoc := riderLoc
		if !isActiveTrackingStatus(evStatus) {
			evLoc = nil
		}
		frame := StateEventFrame{
			Kind:          domain.TrackEventKindStateEvent,
			OrderSeq:      ev.OrderSeq,
			OrderID:       snap.ID,
			Status:        evStatus,
			RiderLocation: evLoc,
			ETASeconds:    eta,
			EventType:     ev.EventType,
			OccurredAt:    ev.CreatedAt,
		}
		if err := send(sse.Message{
			IDString: strconv.Itoa(ev.OrderSeq),
			Data:     frame,
		}); err != nil {
			return lastSent, false
		}
		lastSent = ev.OrderSeq
	}
	return lastSent, true
}

type staleLocationTimer struct {
	timer *time.Timer
	ch    <-chan time.Time
}

func (t *staleLocationTimer) arm(d time.Duration) {
	if t.timer == nil {
		t.timer = time.NewTimer(d)
	} else {
		t.timer.Stop()
		t.timer.Reset(d)
	}
	t.ch = t.timer.C
}

func (t *staleLocationTimer) disarm() {
	if t.timer != nil {
		t.timer.Stop()
	}
	t.ch = nil
}

func withShutdownCancel(ctx, shutdownCtx context.Context) (context.Context, func()) {
	if shutdownCtx == nil {
		return ctx, func() {}
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	stopAfter := context.AfterFunc(shutdownCtx, cancel)
	return cancelCtx, func() {
		stopAfter()
		cancel()
	}
}

func (t *staleLocationTimer) armIfActive(state streamState, d time.Duration) {
	if state.hasLiveLoc && isActiveTrackingStatus(state.snap.Status) {
		t.arm(d)
	}
}

func (h *Handler) streamLoop(ctx context.Context, sub Subscription, state streamState, send sse.Sender) {
	heartbeat := time.NewTimer(h.deps.HeartbeatInterval)
	defer heartbeat.Stop()

	var stale staleLocationTimer
	defer stale.disarm()
	stale.armIfActive(state, h.deps.StaleRiderInterval)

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
		case <-stale.ch:
			if !h.handleStaleLocationTick(ctx, &state, &stale, send) {
				return
			}
		case payload, ok := <-msgCh:
			if !ok {
				return
			}
			if !h.handlePubSubMessage(payload, &state, &stale, send) {
				return
			}
		}
	}
}

func (h *Handler) handleStaleLocationTick(ctx context.Context, state *streamState, stale *staleLocationTimer, send sse.Sender) bool {
	stale.disarm()
	if !isActiveTrackingStatus(state.snap.Status) {
		state.hasLiveLoc = false
		return true
	}
	if freshLoc := h.fetchRiderLocation(ctx, state.snap.Status, state.snap.RiderID); freshLoc != nil {
		stale.arm(h.deps.StaleRiderInterval)
		return true
	}
	state.hasLiveLoc = false
	frame := LocationTickFrame{
		Kind:          domain.TrackEventKindLocationTick,
		OrderSeq:      0,
		OrderID:       state.snap.ID,
		Status:        state.snap.Status,
		RiderLocation: nil,
		ETASeconds:    computeSnapshotETA(state.snap, nil),
		EventType:     "LOCATION_STALE",
		OccurredAt:    time.Now().UTC(),
	}
	return send(sse.Message{Data: frame}) == nil
}

func (h *Handler) handlePubSubMessage(payload string, state *streamState, stale *staleLocationTimer, send sse.Sender) bool {
	var ev domain.TrackEvent
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		if h.deps.Logger != nil {
			h.deps.Logger.Warn("dropping malformed pubsub track event",
				slog.String("order_id", state.snap.ID.String()),
				slog.String("error", err.Error()),
			)
		}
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
	h.updateStreamStaleTimer(ev, state, stale)
	return ev.Kind != domain.TrackEventKindStateEvent || !ev.Status.IsTerminal()
}

func (h *Handler) updateStreamStaleTimer(ev domain.TrackEvent, state *streamState, stale *staleLocationTimer) {
	switch ev.Kind {
	case domain.TrackEventKindLocationTick:
		if ev.RiderLocation != nil && isActiveTrackingStatus(ev.Status) {
			state.snap.Status = ev.Status
			state.hasLiveLoc = true
			stale.arm(h.deps.StaleRiderInterval)
		} else {
			state.hasLiveLoc = false
			stale.disarm()
		}
	case domain.TrackEventKindStateEvent:
		state.snap.Status = ev.Status
		if !isActiveTrackingStatus(ev.Status) {
			state.hasLiveLoc = false
			stale.disarm()
		} else if ev.RiderLocation != nil {
			state.hasLiveLoc = true
			stale.arm(h.deps.StaleRiderInterval)
		}
	case domain.TrackEventKindSnapshot:
		state.snap.Status = ev.Status
		if !isActiveTrackingStatus(ev.Status) {
			state.hasLiveLoc = false
			stale.disarm()
		}
	}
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
	return domain.CalculateBatchedETA(domain.ETAInput{
		Status:               snap.Status,
		HasRider:             snap.RiderID != nil,
		RemainingPrepSeconds: remaining,
		Restaurant:           snap.RestCoords,
		Dropoff:              snap.Dropoff,
		Rider:                riderLoc,
	}, snap.RouteStops, snap.ID)
}

func eventTypeToStatus(eventType string, fallback domain.OrderStatus) domain.OrderStatus {
	switch eventType {
	case "ORDER_PLACED", "PAYMENT_SUCCEEDED", "PAYMENT_FAILED":
		return domain.OrderStatusPlaced
	case "ORDER_ACCEPTED":
		return domain.OrderStatusAccepted
	case "ORDER_READY", "OFFER_CREATED", "OFFER_EXPIRED", "RIDER_ASSIGNED":
		return domain.OrderStatusReady
	case "ORDER_PICKED_UP":
		return domain.OrderStatusPickedUp
	case "ORDER_DELIVERED":
		return domain.OrderStatusDelivered
	case "ORDER_CANCELLED":
		return domain.OrderStatusCancelled
	default:
		return fallback
	}
}

func withWriteDeadline(rc *http.ResponseController, d time.Duration, send sse.Sender) sse.Sender {
	if rc == nil {
		return send
	}
	return func(msg sse.Message) error {
		if err := rc.SetWriteDeadline(time.Now().Add(d)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
		return send(msg)
	}
}
