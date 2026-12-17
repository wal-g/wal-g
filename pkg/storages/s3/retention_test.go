package s3_test

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/s3"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestExtendRetentionFromConfig(t *testing.T) {
	for _, tc := range []struct {
		name, period, mode, wantMode string
		existingMode                 string
		offset                       time.Duration
		wantError                    bool
	}{
		{name: "disabled"},
		{name: "explicitly disabled", period: "-1", mode: "COMPLIANCE"},
		{name: "default mode", period: "3600", wantMode: "GOVERNANCE"},
		{name: "compliance", period: "3600", mode: "COMPLIANCE", wantMode: "COMPLIANCE"},
		{name: "old longer lock", period: "3600", mode: "COMPLIANCE", wantMode: "COMPLIANCE",
			offset: time.Hour, existingMode: "COMPLIANCE"},
		{name: "write already applied", period: "3600", mode: "COMPLIANCE", wantMode: "COMPLIANCE",
			existingMode: "COMPLIANCE"},
		{name: "insufficient lock", period: "3600", mode: "COMPLIANCE", wantMode: "COMPLIANCE",
			offset: -time.Hour, existingMode: "COMPLIANCE", wantError: true},
		{name: "weaker mode", period: "3600", mode: "COMPLIANCE", wantMode: "COMPLIANCE",
			offset: time.Hour, existingMode: "GOVERNANCE", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var methods []string
			var lock struct {
				Mode            string
				RetainUntilDate time.Time
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				methods = append(methods, r.Method)
				if r.URL.Path != "/bucket/prefix/seg0/aosegments/old" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				switch r.Method {
				case http.MethodPut:
					if !r.URL.Query().Has("retention") || r.Header.Get("X-Amz-Bypass-Governance-Retention") != "" {
						t.Errorf("unexpected retention request %s", r.URL)
					}
					if err := xml.NewDecoder(r.Body).Decode(&lock); err != nil {
						t.Error(err)
					}
					if tc.existingMode != "" {
						w.WriteHeader(http.StatusForbidden)
					}
				case http.MethodHead:
					until := lock.RetainUntilDate.Add(tc.offset)
					w.Header().Set("X-Amz-Object-Lock-Mode", tc.existingMode)
					w.Header().Set("X-Amz-Object-Lock-Retain-Until-Date", until.Format(time.RFC3339Nano))
				default:
					t.Errorf("unexpected request %s", r.Method)
				}
			}))
			t.Cleanup(server.Close)
			settings := map[string]string{
				"AWS_ENDPOINT": server.URL, "AWS_REGION": "us-east-1", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
				"AWS_S3_FORCE_PATH_STYLE": "true", "S3_SKIP_VALIDATION": "true", "UPLOAD_CONCURRENCY": "1",
				"S3_RETENTION_MODE": tc.mode,
			}
			if tc.period != "" {
				settings["S3_RETENTION_PERIOD"] = tc.period
			}
			st, err := s3.ConfigureStorage(t.Context(), "s3://bucket/prefix", settings)
			require.NoError(t, err)
			folder := st.RootFolder().GetSubFolder("seg0")
			before := time.Now()
			err = storage.ExtendRetention(t.Context(), folder, "aosegments/old")
			if tc.wantError {
				require.ErrorContains(t, err, "aosegments/old")
			} else {
				require.NoError(t, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if tc.wantMode == "" {
				require.Empty(t, methods)
				return
			}
			want := []string{"PUT"}
			if tc.existingMode != "" {
				want = append(want, "HEAD")
			}
			require.Equal(t, want, methods)
			require.Equal(t, tc.wantMode, lock.Mode)
			require.WithinRange(t, lock.RetainUntilDate, before.Add(time.Hour), time.Now().Add(time.Hour+time.Second))
		})
	}
}
