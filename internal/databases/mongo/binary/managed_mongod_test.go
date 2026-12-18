package binary

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAwaitMongodServiceConnectsOnFirstRound(t *testing.T) {
	done := make(chan struct{})
	rounds := 0

	svc, err := awaitMongodService(t.Context(), done, func() error {
		t.Error("mongod exit status must not be observed after a successful connect")
		return nil
	}, func(context.Context) (*MongodService, error) {
		rounds++
		return &MongodService{Context: t.Context()}, nil
	}, nil)

	require.NoError(t, err)
	require.NotNil(t, svc)
	require.Equal(t, 1, rounds)
}

func TestAwaitMongodServiceRetriesUntilMongodAcceptsConnections(t *testing.T) {
	prevDelay := mongodReconnectRetryDelay
	mongodReconnectRetryDelay = time.Millisecond
	t.Cleanup(func() { mongodReconnectRetryDelay = prevDelay })

	done := make(chan struct{})
	rounds := 0

	svc, err := awaitMongodService(t.Context(), done, func() error {
		t.Error("mongod exit status must not be observed after a successful connect")
		return nil
	}, func(context.Context) (*MongodService, error) {
		rounds++
		if rounds == 1 {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &MongodService{Context: t.Context()}, nil
	}, nil)

	require.NoError(t, err)
	require.NotNil(t, svc)
	require.Equal(t, 2, rounds)
}

func TestAwaitMongodServiceStopsWhenMongodExitsDuringConnect(t *testing.T) {
	done := make(chan struct{})
	exitErr := errors.New("mongod exited: signal: killed")
	connectStarted := make(chan struct{})
	var connectOnce sync.Once

	go func() {
		<-connectStarted
		close(done)
	}()

	_, err := awaitMongodService(t.Context(), done, func() error { return exitErr },
		func(context.Context) (*MongodService, error) {
			connectOnce.Do(func() { close(connectStarted) })
			// The round stays in flight until the mongod process exits.
			<-done
			return nil, errors.New("dial tcp: connection refused")
		}, nil)

	require.ErrorIs(t, err, exitErr)
	require.ErrorContains(t, err, "mongod exited before accepting connections")
	select {
	case <-connectStarted:
	default:
		t.Fatal("connect must have started before the mongod exit was observed")
	}
}

func TestAwaitMongodServiceStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	connectStarted := make(chan struct{})
	var connectOnce sync.Once

	go func() {
		<-connectStarted
		cancel()
	}()

	_, err := awaitMongodService(ctx, done, func() error {
		t.Error("mongod exit status must not be observed on context cancellation")
		return nil
	}, func(connectCtx context.Context) (*MongodService, error) {
		connectOnce.Do(func() { close(connectStarted) })
		<-connectCtx.Done()
		return nil, connectCtx.Err()
	}, nil)

	require.ErrorIs(t, err, context.Canceled)
}

func TestAwaitMongodServiceBindsClientToCallerContext(t *testing.T) {
	done := make(chan struct{})

	svc, err := awaitMongodService(t.Context(), done, func() error { return nil },
		func(context.Context) (*MongodService, error) {
			// The service returned by the round carries the per-round context; the
			// caller must receive one bound to the caller's context instead.
			return &MongodService{Context: context.Background()}, nil
		}, nil)

	require.NoError(t, err)
	require.Equal(t, t.Context(), svc.Context)
}

func TestAwaitMongodServiceStopsOnStalledMongod(t *testing.T) {
	prevInterval, prevRounds := mongodProgressSampleInterval, mongodProgressStallRounds
	mongodProgressSampleInterval, mongodProgressStallRounds = time.Millisecond, 3
	t.Cleanup(func() {
		mongodProgressSampleInterval, mongodProgressStallRounds = prevInterval, prevRounds
	})

	done := make(chan struct{})
	var sample uint64

	_, err := awaitMongodService(t.Context(), done, func() error {
		t.Error("mongod exit status must not be observed when the mongod is wedged")
		return nil
	}, func(context.Context) (*MongodService, error) {
		return nil, errors.New("dial tcp: connection refused")
	}, func() (uint64, error) {
		return atomic.AddUint64(&sample, 0), nil // constant: no progress
	})

	require.ErrorContains(t, err, "mongod appears wedged")
}

func TestAwaitMongodServiceContinuesWhenMongodProgresses(t *testing.T) {
	prevInterval, prevRounds := mongodProgressSampleInterval, mongodProgressStallRounds
	mongodProgressSampleInterval, mongodProgressStallRounds = time.Millisecond, 3
	t.Cleanup(func() {
		mongodProgressSampleInterval, mongodProgressStallRounds = prevInterval, prevRounds
	})
	prevDelay := mongodReconnectRetryDelay
	mongodReconnectRetryDelay = time.Millisecond
	t.Cleanup(func() { mongodReconnectRetryDelay = prevDelay })

	done := make(chan struct{})
	var sample uint64
	rounds := 0

	// The mongod needs more connect rounds than the watchdog's stall budget
	// would allow if it miscounted; a progressing sampler must keep the wait
	// alive until the port opens.
	svc, err := awaitMongodService(t.Context(), done, func() error { return nil },
		func(context.Context) (*MongodService, error) {
			rounds++
			if rounds < 10 {
				return nil, fmt.Errorf("round %d: dial tcp: connection refused", rounds)
			}
			return &MongodService{Context: t.Context()}, nil
		}, func() (uint64, error) {
			return atomic.AddUint64(&sample, 1), nil
		})

	require.NoError(t, err)
	require.NotNil(t, svc)
	require.GreaterOrEqual(t, rounds, 10)
}

func TestWatchMongodStallReportsNoProgress(t *testing.T) {
	prevInterval, prevRounds := mongodProgressSampleInterval, mongodProgressStallRounds
	mongodProgressSampleInterval, mongodProgressStallRounds = time.Millisecond, 3
	t.Cleanup(func() {
		mongodProgressSampleInterval, mongodProgressStallRounds = prevInterval, prevRounds
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stalled := make(chan struct{})

	var sample uint64
	go watchMongodStall(ctx, func() (uint64, error) {
		return atomic.AddUint64(&sample, 0), nil // frozen counters
	}, stalled)

	select {
	case <-stalled:
	case <-time.After(10 * time.Second):
		t.Fatal("watchdog did not report a stalled mongod")
	}
}

func TestWatchMongodStallStaysQuietWhenProgressing(t *testing.T) {
	prevInterval, prevRounds := mongodProgressSampleInterval, mongodProgressStallRounds
	mongodProgressSampleInterval, mongodProgressStallRounds = time.Millisecond, 5
	t.Cleanup(func() {
		mongodProgressSampleInterval, mongodProgressStallRounds = prevInterval, prevRounds
	})

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	stalled := make(chan struct{})

	var sample uint64
	go watchMongodStall(ctx, func() (uint64, error) {
		return atomic.AddUint64(&sample, 1), nil
	}, stalled)

	select {
	case <-stalled:
		t.Fatal("watchdog reported a stall for a progressing mongod")
	case <-ctx.Done():
		// watchdog stayed quiet for the whole run
	}
}

func TestWatchMongodStallDisabledOnSamplingError(t *testing.T) {
	prevInterval, prevRounds := mongodProgressSampleInterval, mongodProgressStallRounds
	mongodProgressSampleInterval, mongodProgressStallRounds = time.Millisecond, 1
	t.Cleanup(func() {
		mongodProgressSampleInterval, mongodProgressStallRounds = prevInterval, prevRounds
	})

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	stalled := make(chan struct{})

	go watchMongodStall(ctx, func() (uint64, error) {
		return 0, errors.New("no such process")
	}, stalled)

	select {
	case <-stalled:
		t.Fatal("watchdog must disable itself when sampling fails")
	case <-ctx.Done():
	}
}

func TestMongodExitedBeforeAcceptingConnectionsReportsExitStatus(t *testing.T) {
	exitErr := errors.New("exit status 1")
	err := mongodExitedBeforeAcceptingConnections(func() error { return exitErr })
	require.ErrorIs(t, err, exitErr)
	require.ErrorContains(t, err, "mongod exited before accepting connections")

	err = mongodExitedBeforeAcceptingConnections(func() error { return nil })
	require.ErrorContains(t, err, "mongod exited cleanly before wal-g could connect")
}
