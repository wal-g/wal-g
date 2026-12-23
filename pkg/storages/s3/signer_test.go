package s3

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4signer "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials/processcreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

func rotatingCredentials() (aws.Credentials, aws.Credentials) {
	return aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret-a", SessionToken: "token-a"},
		aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret-b", SessionToken: "token-b"}
}

func TestSigV4SignerSecretRotation(t *testing.T) {
	a, b := rotatingCredentials()
	signingTime := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	sign := func(signer s3.HTTPSignerV4, creds aws.Credentials) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://bucket.s3.amazonaws.com/a%20b", nil)
		require.NoError(t, err)
		err = signer.SignHTTP(t.Context(), creds, req, "UNSIGNED-PAYLOAD", "s3", "us-east-1", signingTime,
			func(o *v4signer.SignerOptions) { o.DisableURIPathEscaping = true })
		require.NoError(t, err)
		return req.Header.Get("Authorization")
	}

	signer := perRequestV4Signer{}
	sign(signer, a)
	got := sign(signer, b)
	require.Equal(t, sign(v4signer.NewSigner(), b), got)
}

func TestS3CredentialProcessSecretRotation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("credential_process requires /bin/cat")
	}
	isolateAWSEnv(t)
	dir := t.TempDir()
	credsPath := filepath.Join(dir, "creds.json")
	writeCredentials := func(creds aws.Credentials) {
		t.Helper()
		expires := time.Now().UTC().Add(time.Hour)
		data, err := json.Marshal(processcreds.CredentialProcessResponse{
			Version:         1,
			AccessKeyID:     creds.AccessKeyID,
			SecretAccessKey: creds.SecretAccessKey,
			SessionToken:    creds.SessionToken,
			Expiration:      &expires,
		})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(credsPath, data, 0600))
	}
	a, b := rotatingCredentials()
	writeCredentials(a)
	configPath := filepath.Join(dir, "config")
	config := fmt.Sprintf("[default]\ncredential_process = /bin/cat %q\n", credsPath)
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0600))
	folder := configureTestStorage(t, map[string]string{sharedConfigFileSetting: configPath})
	client := folder.s3API.(*s3.Client)

	head := func() *http.Request {
		t.Helper()
		var sent *http.Request
		transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			sent = req.Clone(t.Context())
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
		})
		_, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String("bucket"),
			Key:    aws.String("a b"),
		}, func(o *s3.Options) { o.HTTPClient = &http.Client{Transport: transport} })
		require.NoError(t, err)
		require.NotNil(t, sent)
		return sent
	}
	require.Equal(t, a.SessionToken, head().Header.Get("X-Amz-Security-Token"))
	writeCredentials(b)
	client.Options().Credentials.(*aws.CredentialsCache).Invalidate()
	req := head()
	require.Equal(t, b.SessionToken, req.Header.Get("X-Amz-Security-Token"))

	signingTime, err := time.Parse("20060102T150405Z", req.Header.Get("X-Amz-Date"))
	require.NoError(t, err)
	payloadHash := req.Header.Get("X-Amz-Content-Sha256")
	require.NotEmpty(t, payloadHash)
	got := req.Header.Get("Authorization")
	req.Header.Del("Authorization")
	err = v4signer.NewSigner().SignHTTP(t.Context(), b, req, payloadHash, "s3", client.Options().Region, signingTime,
		func(o *v4signer.SignerOptions) { o.DisableURIPathEscaping = true })
	require.NoError(t, err)
	require.Equal(t, req.Header.Get("Authorization"), got)
}
