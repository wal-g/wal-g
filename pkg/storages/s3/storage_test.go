package s3

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestS3PartSizeModeConfiguration(t *testing.T) {
	baseSettings := map[string]string{
		endpointSetting:          "HTTP://s3.example.test/",
		skipValidationSetting:    "true",
		uploadConcurrencySetting: "1",
	}

	automaticStorage, err := ConfigureStorage(t.Context(), "s3://bucket/prefix", baseSettings)
	assert.NoError(t, err)
	automaticFolder := automaticStorage.RootFolder().(*Folder)
	assert.True(t, automaticFolder.uploader.autoPartSize)

	baseSettings[maxPartSizeSetting] = "33554432"
	explicitStorage, err := ConfigureStorage(t.Context(), "s3://bucket/prefix", baseSettings)
	assert.NoError(t, err)
	explicitFolder := explicitStorage.RootFolder().(*Folder)
	assert.False(t, explicitFolder.uploader.autoPartSize)
	assert.Equal(t, int64(33554432), explicitFolder.uploader.partSize)
}

func TestS3FolderCreatesWithoutAdditionalHeaders(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			skipValidationSetting:    "true",
			uploadConcurrencySetting: "1",
		})

	assert.NoError(t, err)
}

func TestS3FolderCreatesWithAdditionalHeadersJSON(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:                 "HTTP://s3.kek.lol.net/",
			skipValidationSetting:           "true",
			uploadConcurrencySetting:        "1",
			requestAdditionalHeadersSetting: `{"X-Yandex-Prioritypass":"ok", "MyHeader":"32", "DROP_TABLE":"true"}`,
		})

	assert.NoError(t, err)
}

func TestS3FolderCreatesWithAdditionalHeadersYAML(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			skipValidationSetting:    "true",
			uploadConcurrencySetting: "1",
			requestAdditionalHeadersSetting: `- X-Yandex-Prioritypass: "ok"
- MyHeader: "32"
- DROP_TABLE: "true"`,
		})

	assert.NoError(t, err)
}

func TestS3FolderRejectsMalformedAdditionalHeaders(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	tests := []struct {
		name    string
		headers string
	}{
		{name: "bool value", headers: "X-Custom-Header: true"},
		{name: "int value", headers: "X-Custom-Header: 123"},
		{name: "empty value", headers: "X-Custom-Header:"},
		{name: "list of strings", headers: "- a"},
		{name: "empty list item", headers: "-"},
		{name: "int value in list", headers: "- X-Custom-Header: 123"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ConfigureStorage(t.Context(), waleS3Prefix,
				map[string]string{
					endpointSetting:                 "HTTP://s3.kek.lol.net/",
					skipValidationSetting:           "true",
					uploadConcurrencySetting:        "1",
					requestAdditionalHeadersSetting: tt.headers,
				})

			assert.ErrorContains(t, err, "decode additional headers for S3 requests")
		})
	}
}

func TestDecodeHeadersRejectsScalar(t *testing.T) {
	_, err := decodeHeaders("true")
	require.EqualError(t, err, "headers expected to be a mapping or list in YAML, got bool")
}

func TestS3FolderResponseHeaderTimeoutDefaultIsDisabled(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			skipValidationSetting:    "true",
			uploadConcurrencySetting: "1",
		})

	assert.NoError(t, err)
}

func TestS3FolderResponseHeaderTimeoutAcceptsValue(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			skipValidationSetting:    "true",
			uploadConcurrencySetting: "1",
			requestTimeoutSetting:    "45",
		})

	assert.NoError(t, err)
}

func TestS3FolderResponseHeaderTimeoutRejectsNonInteger(t *testing.T) {
	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	_, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			skipValidationSetting:    "true",
			uploadConcurrencySetting: "1",
			requestTimeoutSetting:    "not-a-number",
		})

	assert.Error(t, err)
}

func TestBuildHTTPClientLeavesTimeoutZeroWhenUnset(t *testing.T) {
	client, err := buildHTTPClient(&Config{}, "")
	require.NoError(t, err)

	transport := underlyingTransport(t, client)
	assert.Equal(t, time.Duration(0), transport.ResponseHeaderTimeout)
}

// Delayed headers time out after the body is written. A slow body, once
// headers have been flushed, does not.
func TestResponseHeaderTimeoutBoundsHeadersOnly(t *testing.T) {
	const headerTimeout = 250 * time.Millisecond
	delayedHeaders := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		timer := time.NewTimer(headerTimeout * 8)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(delayedHeaders.Close)
	slowBody := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		time.Sleep(headerTimeout * 3)
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(slowBody.Close)

	client, err := buildHTTPClient(&Config{RequestTimeout: headerTimeout}, "")
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, delayedHeaders.URL, strings.NewReader("payload"))
	require.NoError(t, err)
	_, err = client.Do(req)
	require.ErrorContains(t, err, "timeout awaiting response headers")

	req, err = http.NewRequestWithContext(t.Context(), http.MethodGet, slowBody.URL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "ok", string(body))
}

func underlyingTransport(t *testing.T, client aws.HTTPClient) *http.Transport {
	t.Helper()
	httpClient, ok := client.(*http.Client)
	require.True(t, ok, "expected *http.Client")
	wrapped, ok := httpClient.Transport.(*loggingTransport)
	require.True(t, ok, "expected loggingTransport wrapper")
	transport, ok := wrapped.underlying.(*http.Transport)
	require.True(t, ok, "expected underlying *http.Transport")
	return transport
}

func TestS3Folder(t *testing.T) {
	t.Skip("Credentials needed to run S3 tests")

	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	st, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting: "HTTP://s3.kek.lol.net/",
		})
	assert.NoError(t, err)

	storage.RunFolderTest(st.RootFolder(), t)
}
func TestS3FolderEndpointSource(t *testing.T) {
	t.Skip("Credentials needed to run S3 tests")

	waleS3Prefix := "s3://test-bucket/wal-g-test-folder/Sub0"
	st, err := ConfigureStorage(t.Context(), waleS3Prefix,
		map[string]string{
			endpointSetting:          "HTTP://s3.kek.lol.net/",
			endpointSourceSetting:    "HTTP://localhost:80/",
			accessKeySetting:         "AKIAIOSFODNN7EXAMPLE",
			secretKeySetting:         "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			uploadConcurrencySetting: "1",
			forcePathStyleSetting:    "True",
		})
	assert.NoError(t, err)

	storage.RunFolderTest(st.RootFolder(), t)
}

func TestAdditionalRetention(t *testing.T) {
	const day = 24 * time.Hour
	for _, tc := range []struct {
		name, mode  string
		baseSeconds int
		extra, want time.Duration
	}{
		{"ordinary upload", "COMPLIANCE", 604800, 0, 7 * day},
		{"shared file", "COMPLIANCE", 604800, 31 * day, 38 * day},
		{"different destination", "COMPLIANCE", 86400, 31 * day, 32 * day},
		{"negative extension", "COMPLIANCE", 604800, -time.Second, 7 * day},
		{"governance", "GOVERNANCE", 604800, day, 7 * day},
		{"bucket default", "COMPLIANCE", -1, day, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uploader := NewUploader(nil, "", "", "", "", tc.mode, tc.baseSeconds)
			ctx := t.Context()
			if tc.extra != 0 {
				ctx = storage.WithAdditionalRetention(ctx, tc.extra)
			}
			before := time.Now()
			input := uploader.createUploadInput(ctx, "bucket", "key", strings.NewReader("data"))
			if tc.baseSeconds == -1 {
				require.Nil(t, input.ObjectLockRetainUntilDate)
				require.Empty(t, input.ObjectLockMode)
				return
			}
			require.Equal(t, tc.mode, string(input.ObjectLockMode))
			require.NotNil(t, input.ObjectLockRetainUntilDate)
			require.WithinRange(t, *input.ObjectLockRetainUntilDate, before.Add(tc.want), time.Now().Add(tc.want))
		})
	}
}

func TestUploadWithoutRetention(t *testing.T) {
	for _, mode := range []string{"GOVERNANCE", "COMPLIANCE"} {
		t.Run(mode, func(t *testing.T) {
			uploader := NewUploader(nil, "", "", "", "", mode, 604800)
			ctx := storage.WithAdditionalRetention(t.Context(), 24*time.Hour)
			input := uploader.createUploadInput(storage.WithoutRetention(ctx), "bucket", "sentinel", strings.NewReader("{}"))
			require.Empty(t, input.ObjectLockMode)
			require.Nil(t, input.ObjectLockRetainUntilDate)

			// The override must not change the shared uploader or caller's context.
			input = uploader.createUploadInput(ctx, "bucket", "binlog", strings.NewReader("data"))
			require.Equal(t, mode, string(input.ObjectLockMode))
			require.NotNil(t, input.ObjectLockRetainUntilDate)
		})
	}
}
