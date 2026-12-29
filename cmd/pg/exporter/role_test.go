package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const testRoleCheckInterval = 15 * time.Second

// fakeChecker returns whatever role was last set.
type fakeChecker struct {
	mu      sync.Mutex
	primary bool
	err     error
	calls   int
}

func (c *fakeChecker) set(primary bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.primary, c.err = primary, err
}

func (c *fakeChecker) IsPrimary(context.Context) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return c.primary, c.err
}

func (c *fakeChecker) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// fakeRun stands in for the wal-g scrapes: it runs until its context is done.
type fakeRun struct {
	mu           sync.Mutex
	starts       int
	stops        int
	running      bool
	cleanupDelay time.Duration
}

func (r *fakeRun) run(ctx context.Context) {
	r.mu.Lock()
	r.starts++
	r.running = true
	r.mu.Unlock()

	<-ctx.Done()
	time.Sleep(r.cleanupDelay) // e.g. waiting for a killed wal-g process

	r.mu.Lock()
	r.stops++
	r.running = false
	r.mu.Unlock()
}

func (r *fakeRun) state() (starts, stops int, running bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.starts, r.stops, r.running
}

type gateHarness struct {
	checker *fakeChecker
	run     *fakeRun
	errs    atomic.Int32
	cancel  context.CancelFunc
	done    chan struct{}
	// stopsAtReturn is the number of stopped runs observed right after Run returned.
	stopsAtReturn int
}

// startGate runs a roleGate in the current synctest bubble.
func startGate(checker *fakeChecker, run *fakeRun) *gateHarness {
	h := &gateHarness{checker: checker, run: run, done: make(chan struct{})}
	gate := &roleGate{
		logger:   slog.New(slog.DiscardHandler),
		checker:  checker,
		interval: testRoleCheckInterval,
		run:      run.run,
		onError:  func(error) { h.errs.Add(1) },
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() {
		gate.Run(ctx)
		_, h.stopsAtReturn, _ = run.state()
		close(h.done)
	}()
	synctest.Wait() // the first check has run
	return h
}

func (h *gateHarness) nextCheck() {
	time.Sleep(testRoleCheckInterval)
	synctest.Wait()
}

func (h *gateHarness) stop(t *testing.T) {
	h.cancel()
	<-h.done
	_, stops, running := h.run.state()
	require.False(t, running, "run must be stopped when Run returns")
	require.Equal(t, stops, h.stopsAtReturn, "Run returned before run had stopped")
}

func requireRun(t *testing.T, run *fakeRun, starts, stops int, running bool) {
	t.Helper()
	gotStarts, gotStops, gotRunning := run.state()
	require.Equal(t, starts, gotStarts, "starts")
	require.Equal(t, stops, gotStops, "stops")
	require.Equal(t, running, gotRunning, "running")
}

func TestRoleGateStaysIdleOnReplica(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checker, run := &fakeChecker{primary: false}, &fakeRun{}
		h := startGate(checker, run)
		require.Equal(t, 1, checker.callCount(), "role must be checked immediately")

		for range 3 {
			h.nextCheck()
		}
		require.Equal(t, 4, checker.callCount())
		requireRun(t, run, 0, 0, false)
		require.Zero(t, h.errs.Load())
		h.stop(t)
	})
}

func TestRoleGateStaysIdleWhenRoleUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checker, run := &fakeChecker{primary: true, err: errors.New("connection refused")}, &fakeRun{}
		h := startGate(checker, run)
		h.nextCheck()
		requireRun(t, run, 0, 0, false)
		require.EqualValues(t, 2, h.errs.Load(), "every failed check must be reported")
		h.stop(t)
	})
}

func TestRoleGateFollowsRoleChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checker, run := &fakeChecker{primary: false}, &fakeRun{}
		h := startGate(checker, run)
		requireRun(t, run, 0, 0, false)

		// Promotion starts the scrapes immediately.
		checker.set(true, nil)
		h.nextCheck()
		requireRun(t, run, 1, 0, true)

		// Staying primary does not restart them.
		h.nextCheck()
		h.nextCheck()
		requireRun(t, run, 1, 0, true)

		// Demotion stops them.
		checker.set(false, nil)
		h.nextCheck()
		requireRun(t, run, 1, 1, false)

		// Promoted again.
		checker.set(true, nil)
		h.nextCheck()
		requireRun(t, run, 2, 1, true)

		// A failed check makes the role unknown: go idle.
		checker.set(true, errors.New("password authentication failed"))
		h.nextCheck()
		requireRun(t, run, 2, 2, false)
		require.EqualValues(t, 1, h.errs.Load())

		// The check recovers.
		checker.set(true, nil)
		h.nextCheck()
		requireRun(t, run, 3, 2, true)

		h.stop(t)
		requireRun(t, run, 3, 3, false)
	})
}

func TestRoleGateWaitsForRunToStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checker, run := &fakeChecker{primary: true}, &fakeRun{cleanupDelay: time.Second}
		h := startGate(checker, run)
		requireRun(t, run, 1, 0, true)

		// On demotion the run is canceled and given time to finish its cleanup.
		checker.set(false, nil)
		h.nextCheck()
		requireRun(t, run, 1, 0, true)
		time.Sleep(time.Second)
		synctest.Wait()
		requireRun(t, run, 1, 1, false)

		// On shutdown Run returns only after the run has stopped.
		checker.set(true, nil)
		h.nextCheck()
		requireRun(t, run, 2, 1, true)
		h.stop(t)
		require.Equal(t, 2, h.stopsAtReturn)
	})
}

func TestParseInRecovery(t *testing.T) {
	result := func(rows ...[][]byte) []*pgconn.Result { return []*pgconn.Result{{Rows: rows}} }

	inRecovery, err := parseInRecovery(result([][]byte{[]byte("t")}))
	require.NoError(t, err)
	require.True(t, inRecovery)

	inRecovery, err = parseInRecovery(result([][]byte{[]byte("f")}))
	require.NoError(t, err)
	require.False(t, inRecovery)

	for name, results := range map[string][]*pgconn.Result{
		"no results":    nil,
		"no rows":       result(),
		"two rows":      result([][]byte{[]byte("t")}, [][]byte{[]byte("t")}),
		"two columns":   result([][]byte{[]byte("t"), []byte("t")}),
		"null value":    result([][]byte{nil}),
		"invalid value": result([][]byte{[]byte("true")}),
	} {
		_, err := parseInRecovery(results)
		require.Error(t, err, name)
	}
}

func TestNewPgRoleCheckerRejectsMalformedDSN(t *testing.T) {
	_, err := newPgRoleChecker("host=localhost port=notaport", time.Second)
	require.Error(t, err)
}

func TestRoleCheckTimeout(t *testing.T) {
	require.Equal(t, 5*time.Second, roleCheckTimeout(15*time.Second))
	require.Equal(t, 2*time.Second, roleCheckTimeout(2*time.Second))
}

func TestPgRoleCheckerConnectionFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	checker, err := newPgRoleChecker(
		fmt.Sprintf("host=127.0.0.1 port=%d user=walg dbname=postgres sslmode=disable", port), 2*time.Second)
	require.NoError(t, err)

	start := time.Now()
	primary, err := checker.IsPrimary(t.Context())
	require.Error(t, err)
	require.False(t, primary)
	require.Equal(t, "connection_failed", roleCheckErrorType(err))
	require.Less(t, time.Since(start), 3*time.Second)
}

// TestPgRoleCheckerRealPostgres runs only when WALG_EXPORTER_TEST_PG_DSN points to a PostgreSQL server.
func TestPgRoleCheckerRealPostgres(t *testing.T) {
	dsn := os.Getenv("WALG_EXPORTER_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("WALG_EXPORTER_TEST_PG_DSN is not set")
	}
	checker, err := newPgRoleChecker(dsn, 5*time.Second)
	require.NoError(t, err)

	primary, err := checker.IsPrimary(t.Context())
	require.NoError(t, err)
	t.Logf("PostgreSQL at %q is primary: %v", dsn, primary)
}
