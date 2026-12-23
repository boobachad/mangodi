package orders

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/boobachad/mangodi/internal/domain"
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

func parseCreateOrderBody(raw []byte) (parsedOrderRequest, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var payload map[string]any
	if err := dec.Decode(&payload); err != nil || payload == nil {
		return parsedOrderRequest{}, domain.NewAppError(http.StatusBadRequest, domain.ErrCodeBadRequest, "invalid JSON request body")
	}

	restID, err := parseRequiredUUID(payload, "restaurant_id")
	if err != nil {
		return parsedOrderRequest{}, err
	}

	custIDVal, hasCustID, err := parseSingleOptionalUUID(payload, "customer_id")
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

	dropoffVal, hasDropoff, err := parseDropoffObjectKey(payload, "dropoff")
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

func parseRequiredUUID(m map[string]any, key string) (uuid.UUID, error) {
	id, found, err := parseSingleOptionalUUID(m, key)
	if err != nil {
		return uuid.Nil, err
	}
	if !found {
		return uuid.Nil, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, key+" is required")
	}
	return id, nil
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

	items := make([]NormalizedItem, 0, len(arr))
	var sum int64
	for _, elem := range arr {
		item, err := parseSingleItem(elem)
		if err != nil {
			return nil, 0, false, err
		}
		sum += int64(item.Qty) * item.PriceScaled
		items = append(items, item)
	}
	return items, sum, true, nil
}

func parseSingleItem(elem any) (NormalizedItem, error) {
	obj, ok := elem.(map[string]any)
	if !ok {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "each item must be an object")
	}

	rawName, _ := obj["name"].(string)
	name := strings.TrimSpace(rawName)
	if name == "" {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item name or item_id is required")
	}

	rawQty, exists := obj["qty"]
	if !exists || rawQty == nil {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item qty is required")
	}
	qty, err := parsePositiveInt(rawQty)
	if err != nil {
		return NormalizedItem{}, err
	}

	rawPrice, exists := obj["price"]
	if !exists || rawPrice == nil {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item price is required")
	}
	priceScaled, err := domain.ParseScaledAmount(rawPrice)
	if err != nil {
		return NormalizedItem{}, err
	}
	if priceScaled < 0 {
		return NormalizedItem{}, domain.NewAppError(http.StatusUnprocessableEntity, domain.ErrCodeValidationError, "item price must be non-negative")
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

func parseDropoffObjectKey(payload map[string]any, key string) (domain.Coords, bool, error) {
	raw, exists := payload[key]
	if !exists || raw == nil {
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
