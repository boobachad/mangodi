package orders

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/domain"
)

const (
	defaultDropoffOffsetDeg = 0.01
	maxIdempotencyKeyLen    = 255
	maxOrderItems           = 100
	maxItemNameLen          = 200
)

type NormalizedItem struct {
	Name        string `json:"name"`
	Qty         int    `json:"qty"`
	PriceScaled int64  `json:"price_scaled"`
}

type parsedOrderRequest struct {
	RestaurantID uuid.UUID
	CustomerID   *uuid.UUID
	Items        []NormalizedItem
	TotalScaled  int64
	Dropoff      *domain.Coords
}

type canonicalHashPayload struct {
	CustomerID   uuid.UUID        `json:"customer_id"`
	RestaurantID uuid.UUID        `json:"restaurant_id"`
	Items        []NormalizedItem `json:"items"`
	TotalScaled  int64            `json:"total_scaled"`
	Dropoff      *domain.Coords   `json:"dropoff,omitempty"`
}

func validateIdempotencyKey(key string) error {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" || len(trimmed) > maxIdempotencyKeyLen {
		return domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "Idempotency-Key header is required (1-255 chars)")
	}
	return nil
}

func parseCreateOrderBody(raw []byte) (parsedOrderRequest, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var payload map[string]any
	if err := dec.Decode(&payload); err != nil || payload == nil {
		return parsedOrderRequest{}, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid JSON request body")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return parsedOrderRequest{}, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid JSON request body")
	}

	restID, err := parseRequiredUUIDAliases(payload, "restaurant_id", "restaurantId")
	if err != nil {
		return parsedOrderRequest{}, err
	}

	custIDVal, hasCustID, err := parseOptionalUUIDAliases(payload, "customer_id", "customerId")
	if err != nil {
		return parsedOrderRequest{}, err
	}
	var custID *uuid.UUID
	if hasCustID {
		custID = &custIDVal
	}

	items, itemsSum, hasItems, err := parseItemsField(payload)
	if err != nil {
		return parsedOrderRequest{}, err
	}

	totalScaled, err := resolveTotalScaled(payload, itemsSum, hasItems)
	if err != nil {
		return parsedOrderRequest{}, err
	}

	dropoffVal, hasDropoff, err := parseDropoffField(payload)
	if err != nil {
		return parsedOrderRequest{}, err
	}
	var dropoff *domain.Coords
	if hasDropoff {
		dropoff = &dropoffVal
	}

	return parsedOrderRequest{
		RestaurantID: restID,
		CustomerID:   custID,
		Items:        items,
		TotalScaled:  totalScaled,
		Dropoff:      dropoff,
	}, nil
}

func parseRequiredUUIDAliases(m map[string]any, keys ...string) (uuid.UUID, error) {
	id, found, err := parseOptionalUUIDAliases(m, keys...)
	if err != nil {
		return uuid.Nil, err
	}
	if !found {
		return uuid.Nil, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, keys[0]+" is required")
	}
	return id, nil
}

func parseOptionalUUIDAliases(m map[string]any, keys ...string) (uuid.UUID, bool, error) {
	var (
		resolved uuid.UUID
		found    bool
		firstKey string
	)
	for _, key := range keys {
		id, present, err := parseSingleOptionalUUID(m, key)
		if err != nil {
			return uuid.Nil, false, err
		}
		if !present {
			continue
		}
		if found && id != resolved {
			return uuid.Nil, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "conflicting values for "+firstKey+" and "+key)
		}
		resolved = id
		found = true
		firstKey = key
	}
	return resolved, found, nil
}

func parseSingleOptionalUUID(m map[string]any, key string) (uuid.UUID, bool, error) {
	v, exists := m[key]
	if !exists || v == nil {
		return uuid.Nil, false, nil
	}
	raw, ok := v.(string)
	if !ok || strings.TrimSpace(raw) == "" {
		return uuid.Nil, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, key+" must be a valid UUID")
	}
	id, err := uuid.Parse(strings.TrimSpace(raw))
	if err != nil {
		return uuid.Nil, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, key+" must be a valid UUID")
	}
	return id, true, nil
}

func parseItemsField(payload map[string]any) ([]NormalizedItem, int64, bool, error) {
	rawItems, exists := payload["items"]
	if !exists || rawItems == nil {
		return make([]NormalizedItem, 0), 0, false, nil
	}
	arr, ok := rawItems.([]any)
	if !ok {
		return nil, 0, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "items must be an array")
	}
	if len(arr) == 0 {
		return nil, 0, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "items must not be empty")
	}
	if len(arr) > maxOrderItems {
		return nil, 0, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "items must not exceed 100")
	}

	items := make([]NormalizedItem, 0, len(arr))
	var sum int64
	for _, elem := range arr {
		item, err := parseSingleItem(elem)
		if err != nil {
			return nil, 0, false, err
		}
		lineTotal, err := mulInt64Exact(int64(item.Qty), item.PriceScaled)
		if err != nil {
			return nil, 0, false, err
		}
		if sum > math.MaxInt64-lineTotal {
			return nil, 0, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "order total overflow")
		}
		sum += lineTotal
		items = append(items, item)
	}
	return items, sum, true, nil
}

func parseSingleItem(elem any) (NormalizedItem, error) {
	obj, ok := elem.(map[string]any)
	if !ok {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "each item must be an object")
	}

	name, err := parseStringAliases(obj, "name", "item_id")
	if err != nil {
		return NormalizedItem{}, err
	}
	if name == "" {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item name or item_id is required")
	}
	if len(name) > maxItemNameLen {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item name must not exceed 200 bytes")
	}

	qty, err := parseQtyAliases(obj, "qty", "quantity")
	if err != nil {
		return NormalizedItem{}, err
	}

	priceScaled, err := parsePriceAliases(obj, "price", "unit_price")
	if err != nil {
		return NormalizedItem{}, err
	}

	return NormalizedItem{
		Name:        name,
		Qty:         qty,
		PriceScaled: priceScaled,
	}, nil
}

func resolveTotalScaled(payload map[string]any, itemsSum int64, hasItems bool) (int64, error) {
	rawTotal, hasTotal := payload["total"]
	if hasItems {
		return resolveItemsTotal(rawTotal, hasTotal, itemsSum)
	}
	return resolveFallbackTotal(rawTotal, hasTotal)
}

func resolveItemsTotal(rawTotal any, hasTotal bool, itemsSum int64) (int64, error) {
	if itemsSum <= 0 {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "computed order total must be positive")
	}
	if !hasTotal || rawTotal == nil {
		return itemsSum, nil
	}
	clientTotal, err := domain.ParseScaledAmount(rawTotal)
	if err != nil {
		return 0, err
	}
	if clientTotal != itemsSum {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "client total does not match sum of items")
	}
	return itemsSum, nil
}

func resolveFallbackTotal(rawTotal any, hasTotal bool) (int64, error) {
	if !hasTotal || rawTotal == nil {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "total or items is required")
	}
	totalScaled, err := domain.ParseScaledAmount(rawTotal)
	if err != nil {
		return 0, err
	}
	if totalScaled <= 0 {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "total must be greater than zero")
	}
	return totalScaled, nil
}

func parseDropoffField(payload map[string]any) (domain.Coords, bool, error) {
	var (
		resolved domain.Coords
		found    bool
	)

	for _, key := range []string{"dropoff", "delivery_location", "deliveryLocation", "delivery_address"} {
		c, ok, err := parseDropoffObjectKey(payload, key)
		if err != nil {
			return domain.Coords{}, false, err
		}
		if !ok {
			continue
		}
		if err := checkDropoffConflict(resolved, found, c); err != nil {
			return domain.Coords{}, false, err
		}
		resolved, found = c, true
	}

	for _, pair := range [][2]string{{"dropoff_lat", "dropoff_lng"}, {"delivery_lat", "delivery_lng"}} {
		c, ok, err := parseDropoffFlatPair(payload, pair[0], pair[1])
		if err != nil {
			return domain.Coords{}, false, err
		}
		if !ok {
			continue
		}
		if err := checkDropoffConflict(resolved, found, c); err != nil {
			return domain.Coords{}, false, err
		}
		resolved, found = c, true
	}

	return resolved, found, nil
}

func parseDropoffObjectKey(payload map[string]any, key string) (domain.Coords, bool, error) {
	raw, exists := payload[key]
	if !exists || raw == nil {
		return domain.Coords{}, false, nil
	}
	if _, isStr := raw.(string); isStr && key == "delivery_address" {
		return domain.Coords{}, false, nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return domain.Coords{}, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, key+" must be an object with lat and lng")
	}
	c, err := parseCoordsObject(obj)
	if err != nil {
		return domain.Coords{}, false, err
	}
	return c, true, nil
}

func parseDropoffFlatPair(payload map[string]any, latKey, lngKey string) (domain.Coords, bool, error) {
	latRaw, hasLat := payload[latKey]
	lngRaw, hasLng := payload[lngKey]
	if !hasLat && !hasLng {
		return domain.Coords{}, false, nil
	}
	if !hasLat || !hasLng {
		return domain.Coords{}, false, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "both "+latKey+" and "+lngKey+" are required")
	}
	c, err := parseCoordsPair(latRaw, lngRaw)
	if err != nil {
		return domain.Coords{}, false, err
	}
	return c, true, nil
}

func checkDropoffConflict(existing domain.Coords, hasExisting bool, candidate domain.Coords) error {
	if hasExisting && existing != candidate {
		return domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "conflicting dropoff location fields")
	}
	return nil
}

func parseCoordsObject(obj map[string]any) (domain.Coords, error) {
	latRaw, hasLat := obj["lat"]
	lngRaw, hasLng := obj["lng"]
	if !hasLat || !hasLng {
		return domain.Coords{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "dropoff lat and lng are required")
	}
	return parseCoordsPair(latRaw, lngRaw)
}

func parseCoordsPair(latRaw, lngRaw any) (domain.Coords, error) {
	lat, err := toFloat64(latRaw)
	if err != nil {
		return domain.Coords{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid dropoff lat")
	}
	lng, err := toFloat64(lngRaw)
	if err != nil {
		return domain.Coords{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "invalid dropoff lng")
	}
	if !domain.ValidCoords(lat, lng) {
		return domain.Coords{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "dropoff coordinates out of valid range")
	}
	return domain.Coords{Lat: lat, Lng: lng}, nil
}

func toFloat64(raw any) (float64, error) {
	switch v := raw.(type) {
	case json.Number:
		return v.Float64()
	case float64:
		return v, nil
	case int:
		return float64(v), nil
	default:
		return 0, fmt.Errorf("unsupported number type %T", raw)
	}
}

func parsePositiveInt(raw any) (int, error) {
	switch v := raw.(type) {
	case json.Number:
		n, err := v.Int64()
		if err != nil || n <= 0 || n > math.MaxInt32 {
			return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item qty must be a positive integer")
		}
		return int(n), nil
	case float64:
		if v <= 0 || v != math.Trunc(v) || v > math.MaxInt32 {
			return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item qty must be a positive integer")
		}
		return int(v), nil
	default:
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item qty must be a positive integer")
	}
}

func parseStringAliases(m map[string]any, keys ...string) (string, error) {
	var (
		resolved string
		found    bool
		firstKey string
	)
	for _, k := range keys {
		v, exists := m[k]
		if !exists || v == nil {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return "", domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, k+" must be a string")
		}
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if found && trimmed != resolved {
			return "", domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "conflicting values for "+firstKey+" and "+k)
		}
		resolved = trimmed
		found = true
		firstKey = k
	}
	return resolved, nil
}

func parseQtyAliases(m map[string]any, keys ...string) (int, error) {
	var (
		resolved int
		found    bool
		firstKey string
	)
	for _, k := range keys {
		v, exists := m[k]
		if !exists || v == nil {
			continue
		}
		qty, err := parsePositiveInt(v)
		if err != nil {
			return 0, err
		}
		if found && qty != resolved {
			return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "conflicting values for "+firstKey+" and "+k)
		}
		resolved = qty
		found = true
		firstKey = k
	}
	if !found {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item qty is required")
	}
	return resolved, nil
}

func parsePriceAliases(m map[string]any, keys ...string) (int64, error) {
	var (
		resolved int64
		found    bool
		firstKey string
	)
	for _, k := range keys {
		v, exists := m[k]
		if !exists || v == nil {
			continue
		}
		price, err := domain.ParseScaledAmount(v)
		if err != nil {
			return 0, err
		}
		if price < 0 {
			return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item price must be non-negative")
		}
		if found && price != resolved {
			return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "conflicting values for "+firstKey+" and "+k)
		}
		resolved = price
		found = true
		firstKey = k
	}
	if !found {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item price is required")
	}
	return resolved, nil
}

func mulInt64Exact(a, b int64) (int64, error) {
	if a == 0 || b == 0 {
		return 0, nil
	}
	if a > math.MaxInt64/b {
		return 0, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item line total overflow")
	}
	return a * b, nil
}

func computeRequestHash(customerID uuid.UUID, req parsedOrderRequest) (string, error) {
	canonical := canonicalHashPayload{
		CustomerID:   customerID,
		RestaurantID: req.RestaurantID,
		Items:        req.Items,
		TotalScaled:  req.TotalScaled,
		Dropoff:      req.Dropoff,
	}
	b, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("marshal canonical request: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func defaultDropoffCoords(rest domain.Coords) domain.Coords {
	lat := rest.Lat + defaultDropoffOffsetDeg
	if lat > 90 {
		lat = rest.Lat - defaultDropoffOffsetDeg
	}
	lng := rest.Lng + defaultDropoffOffsetDeg
	if lng > 180 {
		lng = rest.Lng - defaultDropoffOffsetDeg
	}
	return domain.Coords{Lat: lat, Lng: lng}
}
