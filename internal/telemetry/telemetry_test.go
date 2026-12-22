package telemetry_test

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/telemetry"
)

func TestLoggerAndRequestIDContext(t *testing.T) {
	t.Parallel()

	ctx := telemetry.WithRequestID(t.Context(), "req-42")
	assert.Equal(t, "req-42", telemetry.RequestIDFromContext(ctx))
	assert.Empty(t, telemetry.RequestIDFromContext(t.Context()))

	var buf bytes.Buffer
	logger := telemetry.NewLogger(&buf)
	logger.Info("boot", "request_id", telemetry.RequestIDFromContext(ctx))

	var record map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &record))
	assert.Equal(t, "boot", record["msg"])
	assert.Equal(t, "req-42", record["request_id"])
}
