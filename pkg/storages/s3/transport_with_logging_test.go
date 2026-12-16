package s3

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/tracelog"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestLoggingTransportLogsRequestBeforeTransportError(t *testing.T) {
	var logs bytes.Buffer
	previousOutput := tracelog.DebugLogger.Writer()
	tracelog.DebugLogger.SetOutput(&logs)
	t.Cleanup(func() { tracelog.DebugLogger.SetOutput(previousOutput) })

	requestURL := "https://eu-central-1/bucket/wal_005/prefix%20with%20spaces/000000010000000000000018.lz4"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		requestURL+"?token=query-secret", nil)
	require.NoError(t, err)
	req.URL.User = url.UserPassword("user", "url-password")
	req.Header.Set("Authorization", "header-secret")
	transportErr := errors.New("DNS lookup failed")
	transport := NewRoundTripperWithLogging(roundTripFunc(func(sent *http.Request) (*http.Response, error) {
		require.Same(t, req, sent)
		require.Contains(t, logs.String(), "HTTP request: GET "+requestURL)
		require.NotContains(t, logs.String(), "url-password")
		require.NotContains(t, logs.String(), "query-secret")
		require.NotContains(t, logs.String(), "header-secret")
		return nil, transportErr
	}))

	resp, err := transport.RoundTrip(req)
	require.Nil(t, resp)
	require.ErrorIs(t, err, transportErr)
}
