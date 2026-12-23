package orders

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestParseCreateOrderBodyBasicItems(t *testing.T) {
	t.Parallel()

	restID := uuid.New().String()
	req, err := parseCreateOrderBody([]byte(`{"restaurant_id":"` + restID + `","items":[{"name":"Biryani","qty":2,"price":120}]}`))
	require.NoError(t, err)
	require.Len(t, req.Items, 1)
	require.Equal(t, int64(24000), req.TotalScaled)
}
