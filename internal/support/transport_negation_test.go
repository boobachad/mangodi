package support

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewOpenAIHTTPClientUsesDedicatedBoundedTransport(t *testing.T) {
	t.Parallel()

	client := newOpenAIHTTPClient()
	require.NotNil(t, client)
	tr, ok := client.Transport.(*http.Transport)
	require.True(t, ok, "expected *http.Transport")
	assert.NotSame(t, http.DefaultTransport, tr)
	assert.Equal(t, 16, tr.MaxIdleConnsPerHost)
	assert.Equal(t, 32, tr.MaxConnsPerHost)
	assert.Equal(t, llmRequestTimeout, tr.ResponseHeaderTimeout)
}

func TestIsPrecededByNegationWordBoundaryAndWillBe(t *testing.T) {
	t.Parallel()

	assert.False(t, isPrecededByNegation("your order will be "), "future 'will be' must not be treated as negation")
	assert.False(t, isPrecededByNegation("the box is knotted "), "substring 'not' inside 'knotted' must not match")
	assert.False(t, isPrecededByNegation("we cannot "), "substring 'not' inside 'cannot' must not match word boundary")

	assert.True(t, isPrecededByNegation("your order is not "))
	assert.True(t, isPrecededByNegation("it has not yet "))
	assert.True(t, isPrecededByNegation("it hasn't been "))
	assert.True(t, isPrecededByNegation("not"))
}
