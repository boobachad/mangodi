package orders

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/boobachad/mangodi/internal/domain"
)

func TestParseCreateOrderBodyRejectsConflictingItemAliases(t *testing.T) {
	t.Parallel()

	restID := uuid.New()
	cases := []struct {
		name string
		body string
	}{
		{
			name: "conflicting name and item_id",
			body: fmt.Sprintf(`{"restaurant_id":%q,"items":[{"name":"Biryani","item_id":"Dosa","qty":1,"price":100}]}`, restID),
		},
		{
			name: "conflicting qty and quantity",
			body: fmt.Sprintf(`{"restaurant_id":%q,"items":[{"name":"Biryani","qty":1,"quantity":2,"price":100}]}`, restID),
		},
		{
			name: "conflicting price and unit_price",
			body: fmt.Sprintf(`{"restaurant_id":%q,"items":[{"name":"Biryani","qty":1,"price":100,"unit_price":200}]}`, restID),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := parseCreateOrderBody([]byte(tc.body))
			var appErr *domain.AppError
			require.ErrorAs(t, err, &appErr)
			assert.Equal(t, http.StatusUnprocessableEntity, appErr.Status)
			assert.Equal(t, domain.ErrCodeValidationError, appErr.Code)
			assert.Contains(t, appErr.Message, "conflicting values")
		})
	}

	matching := fmt.Sprintf(`{"restaurant_id":%q,"items":[{"name":"Biryani","item_id":"Biryani","qty":2,"quantity":2,"price":150,"unit_price":"150.00"}]}`, restID)
	parsed, err := parseCreateOrderBody([]byte(matching))
	require.NoError(t, err)
	require.Len(t, parsed.Items, 1)
	assert.Equal(t, "Biryani", parsed.Items[0].Name)
	assert.Equal(t, 2, parsed.Items[0].Qty)
	assert.Equal(t, int64(30000), parsed.TotalScaled)
}
