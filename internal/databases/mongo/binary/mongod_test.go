package binary

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMakeBsonRsMembers(t *testing.T) {
	assert.Equal(t, bson.A{}, makeBsonRsMembers(RsConfig{}))
	assert.Equal(t, bson.A{bson.M{"_id": 0, "host": "localhost:1234"}}, makeBsonRsMembers(RsConfig{
		RsMembers:   []string{"localhost:1234"},
		RsMemberIDs: []int{0},
	}))
	assert.Equal(t,
		bson.A{
			bson.M{"_id": 0, "host": "localhost:1234"},
			bson.M{"_id": 1, "host": "localhost:5678"},
			bson.M{"_id": 2, "host": "remotehost:9876"},
		},
		makeBsonRsMembers(RsConfig{
			RsName:      "",
			RsMembers:   []string{"localhost:1234", "localhost:5678", "remotehost:9876"},
			RsMemberIDs: []int{0, 1, 2},
		}))
	assert.Equal(t,
		bson.A{
			bson.M{"_id": 4, "host": "localhost:1234"},
			bson.M{"_id": 5, "host": "localhost:5678"},
			bson.M{"_id": 0, "host": "remotehost:9876"},
		},
		makeBsonRsMembers(RsConfig{
			RsName:      "",
			RsMembers:   []string{"localhost:1234", "localhost:5678", "remotehost:9876"},
			RsMemberIDs: []int{4, 5, 0},
		}))
}

func TestMongoConnectRetryOptionsHonorMaxTries(t *testing.T) {
	attempts := 0
	_, err := backoff.Retry(context.Background(), func() (*mongo.Client, error) {
		attempts++
		return nil, errors.New("dial tcp: connection refused")
	}, mongoConnectRetryOptions(mongoConnectElapsedBudget(10*time.Minute))...)

	require.Error(t, err)
	require.Equal(t, mongoConnectRetries+1, attempts)
}

func TestMongoConnectElapsedBudget(t *testing.T) {
	// The ceiling must cover the full tries budget for slow-timeout connects;
	// backoff's fixed 15-minute default trimmed it to ~2 attempts.
	assert.Equal(t, 41*time.Minute, mongoConnectElapsedBudget(10*time.Minute))
	assert.Greater(t, mongoConnectElapsedBudget(10*time.Minute), backoff.DefaultMaxElapsedTime)
	// It must scale with the configured timeout (ComputeMongoStartTimeout
	// yields 40 minutes per TiB).
	assert.Equal(t, 161*time.Minute, mongoConnectElapsedBudget(40*time.Minute))
}
