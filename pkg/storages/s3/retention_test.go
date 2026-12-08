package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

type retentionClient struct {
	API
	head  awss3.HeadObjectOutput
	put   *awss3.PutObjectRetentionInput
	err   error
	apply bool
}

func (c *retentionClient) HeadObject(context.Context, *awss3.HeadObjectInput, ...func(*awss3.Options)) (*awss3.HeadObjectOutput, error) {
	out := c.head
	return &out, nil
}

func (c *retentionClient) PutObjectRetention(_ context.Context, in *awss3.PutObjectRetentionInput, _ ...func(*awss3.Options)) (*awss3.PutObjectRetentionOutput, error) {
	c.put = in
	if c.apply {
		c.head.ObjectLockMode = types.ObjectLockModeCompliance
		c.head.ObjectLockRetainUntilDate = in.Retention.RetainUntilDate
	}
	return nil, c.err
}

func TestExtendObjectComplianceRetention(t *testing.T) {
	until := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	for _, tc := range []struct {
		name                              string
		offset                            time.Duration
		mode                              types.ObjectLockMode
		fail, applied, wantPut, wantError bool
	}{
		{"extend", -time.Hour, types.ObjectLockModeCompliance, false, true, true, false},
		{"already extended", 0, types.ObjectLockModeCompliance, false, false, false, false},
		{"old longer lock", time.Hour, types.ObjectLockModeCompliance, false, false, false, false},
		{"upgrade governance", time.Hour, types.ObjectLockModeGovernance, false, true, true, false},
		{"lost response", -time.Hour, types.ObjectLockModeCompliance, true, true, true, false},
		{"access denied", -time.Hour, types.ObjectLockModeCompliance, true, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := until.Add(tc.offset)
			client := &retentionClient{apply: tc.applied, head: awss3.HeadObjectOutput{
				VersionId: aws.String("selected-version"), ObjectLockMode: tc.mode, ObjectLockRetainUntilDate: &old,
			}}
			if tc.fail {
				client.err = errors.New("request failed")
			}
			uploader := NewUploader(nil, "", "", "", "", "COMPLIANCE", 86400)
			folder := NewFolder(client, uploader, "prefix", &Config{Bucket: "bucket"})
			err := folder.RetainObject(t.Context(), "shared", until)
			if tc.wantError {
				require.ErrorIs(t, err, client.err)
			} else {
				require.NoError(t, err)
			}
			if !tc.wantPut {
				require.Nil(t, client.put)
				return
			}
			require.Equal(t, "prefix/shared", aws.ToString(client.put.Key))
			require.Equal(t, "selected-version", aws.ToString(client.put.VersionId))
			require.Equal(t, types.ObjectLockRetentionModeCompliance, client.put.Retention.Mode)
			require.False(t, client.put.Retention.RetainUntilDate.Before(old))
			require.False(t, client.put.Retention.RetainUntilDate.Before(until))
			ctx := storage.WithRetentionDeadline(t.Context(), until)
			input := uploader.createUploadInput(ctx, "bucket", "sentinel", strings.NewReader("{}"))
			require.Equal(t, until, *input.ObjectLockRetainUntilDate)
		})
	}
}

func TestPutObjectRetentionRequest(t *testing.T) {
	until := time.Now().UTC().Truncate(time.Second).Add(24 * time.Hour)
	put := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bucket/prefix/segment" {
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("x-amz-version-id", "v1")
			w.Header().Set("x-amz-object-lock-mode", "COMPLIANCE")
			w.Header().Set("x-amz-object-lock-retain-until-date", until.Add(-time.Hour).Format(time.RFC3339))
		case http.MethodPut:
			if !r.URL.Query().Has("retention") || r.URL.Query().Get("versionId") != "v1" {
				http.Error(w, "missing retention or version ID", http.StatusBadRequest)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			put <- string(body)
		default:
			http.Error(w, "unexpected method", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	st, err := ConfigureStorage(t.Context(), "s3://bucket/prefix", map[string]string{
		"AWS_ENDPOINT": server.URL, "AWS_REGION": "us-east-1", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
		"AWS_S3_FORCE_PATH_STYLE": "true", "S3_SKIP_VALIDATION": "true", "UPLOAD_CONCURRENCY": "1",
		"S3_RETENTION_PERIOD": "604800", "S3_RETENTION_MODE": "COMPLIANCE",
	})
	require.NoError(t, err)
	retention := st.RootFolder().(storage.ObjectRetention)
	require.Equal(t, 7*24*time.Hour, retention.CompliancePeriod())
	require.NoError(t, retention.RetainObject(t.Context(), "segment", until))
	select {
	case body := <-put:
		require.Contains(t, body, "<Mode>COMPLIANCE</Mode>")
		require.Contains(t, body, until.Format("2006-01-02T15:04:05"))
	default:
		t.Fatal("expected a retention update")
	}
}
