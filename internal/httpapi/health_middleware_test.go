package httpapi_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/boobachad/mangodi/internal/httpapi"
)

func TestNewHTTPServerSetsReadTimeoutAndPreservesZeroWriteTimeout(t *testing.T) {
	srv := httpapi.NewHTTPServer(":8080", http.NewServeMux())
	assert.Equal(t, 5*time.Second, srv.ReadHeaderTimeout)
	assert.Equal(t, 15*time.Second, srv.ReadTimeout)
	assert.Equal(t, time.Duration(0), srv.WriteTimeout)
	assert.Equal(t, 65*time.Second, srv.IdleTimeout)
}
