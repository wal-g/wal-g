package binary

import (
	"context"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
)

type supervisedMongod interface {
	URI() string
	Done() <-chan struct{}
	Wait() error
	Connect(context.Context) error
	Shutdown(context.Context) error
	Stop()
	Close()
}

type managedMongod struct {
	process *MongodProcess
	service *MongodService
	done    chan struct{}
	waitErr error
}

func startManagedMongod(
	ctx context.Context,
	minimalConfigPath string,
	replayArgs ReplyOplogConfig,
) (supervisedMongod, error) {
	process := Mongod(minimalConfigPath)
	if !replayArgs.WithCatchUpReconfig {
		process.WithParams(DisableLogicalSessionCacheRefresh, TakeUnstableCheckpointOnShutdown)
	}
	if replayArgs.Partial {
		process.WithRestore()
	}
	return startManagedMongodProcess(ctx, process)
}

func startManagedMongodProcess(ctx context.Context, process *MongodProcess) (supervisedMongod, error) {
	if _, err := process.Start(ctx); err != nil {
		return nil, err
	}

	mongod := &managedMongod{process: process, done: make(chan struct{})}
	go func() {
		mongod.waitErr = process.Wait()
		close(mongod.done)
	}()
	return mongod, nil
}

func recoverOplogBeforeCatchUp(ctx context.Context, minimalConfigPath string) error {
	process := Mongod(minimalConfigPath).
		WithParams(RecoverFromOplogAsStandalone, StartupRecoveryForRestore, TakeUnstableCheckpointOnShutdown)
	mongod, err := startManagedMongodProcess(ctx, process)
	if err != nil {
		return err
	}
	defer mongod.Close()

	if err := mongod.Connect(ctx); err != nil {
		return err
	}
	if err := mongod.Shutdown(ctx); err != nil {
		return err
	}
	return mongod.Wait()
}

func (m *managedMongod) URI() string {
	return m.process.GetURI()
}

func (m *managedMongod) Done() <-chan struct{} {
	return m.done
}

func (m *managedMongod) Wait() error {
	<-m.done
	return m.waitErr
}

const managedMongodConnectTimeout = 10 * time.Minute

var mongodReconnectRetryDelay = 5 * time.Second

func (m *managedMongod) Connect(ctx context.Context) error {
	service, err := awaitMongodService(ctx, m.done, m.Wait, func(connectCtx context.Context) (*MongodService, error) {
		return CreateMongodService(connectCtx, "wal-g oplog replay", m.URI(), managedMongodConnectTimeout)
	}, newMongodStallSampler(m.process))
	if err != nil {
		return err
	}
	m.service = service
	return nil
}

func (m *managedMongod) Shutdown(ctx context.Context) error {
	return m.service.Shutdown(ctx)
}

func (m *managedMongod) Stop() {
	select {
	case <-m.done:
	default:
		m.process.Close()
	}
}

func (m *managedMongod) Close() {
	m.Stop()
	_ = m.Wait()
	if m.service == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), mongoDisconnectTimeout)
	defer cancel()
	if err := m.service.MongoClient.Disconnect(ctx); err != nil {
		tracelog.WarningLogger.Printf("Unable to disconnect supervised mongod client: %v", err)
	}
}

// mongodStallSampler returns a monotonic aggregate of the mongod process
// activity (CPU and IO counters); only deltas matter. A nil sampler disables
// the wedged watchdog.
type mongodStallSampler func() (uint64, error)

func newMongodStallSampler(process *MongodProcess) mongodStallSampler {
	pid := process.pid()
	if pid <= 0 {
		return nil
	}
	return func() (uint64, error) {
		return sampleMongodProc(pid)
	}
}

var (
	mongodProgressSampleInterval = 30 * time.Second
	mongodProgressStallRounds    = 20 // 10 minutes without any CPU or IO progress
)

// awaitMongodService keeps connecting to a wal-g-managed mongod until it
// accepts connections, its process exits, or ctx is done.
func awaitMongodService(
	ctx context.Context,
	done <-chan struct{},
	exitStatus func() error,
	connect func(context.Context) (*MongodService, error),
	stallSampler mongodStallSampler,
) (*MongodService, error) {
	type connectResult struct {
		service *MongodService
		err     error
	}

	stalled := make(chan struct{})
	if stallSampler != nil {
		watchCtx, cancelWatch := context.WithCancel(ctx)
		defer cancelWatch()
		go watchMongodStall(watchCtx, stallSampler, stalled)
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-done:
			return nil, mongodExitedBeforeAcceptingConnections(exitStatus)
		default:
		}

		connectCtx, cancelConnect := context.WithCancel(ctx)
		results := make(chan connectResult, 1)
		go func() {
			service, err := connect(connectCtx)
			results <- connectResult{service: service, err: err}
		}()

		select {
		case <-ctx.Done():
			cancelConnect()
			return nil, ctx.Err()
		case <-done:
			cancelConnect()
			return nil, mongodExitedBeforeAcceptingConnections(exitStatus)
		case <-stalled:
			cancelConnect()
			return nil, mongodWedgedError()
		case res := <-results:
			cancelConnect()
			if res.err == nil {
				// The client is independent of the per-round context; rebind the service
				// to the caller's context so later operations are not canceled with it.
				return &MongodService{Context: ctx, MongoClient: res.service.MongoClient}, nil
			}
			tracelog.WarningLogger.Printf("mongod is not accepting connections yet: %+v", res.err)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-done:
			return nil, mongodExitedBeforeAcceptingConnections(exitStatus)
		case <-stalled:
			return nil, mongodWedgedError()
		case <-time.After(mongodReconnectRetryDelay):
		}
	}
}

// watchMongodStall closes stalled when the sampled mongod process makes no
// progress for mongodProgressStallRounds consecutive intervals. Sampling errors
// disable the watchdog: the wait then falls back to the mongod process
// lifetime instead of risking a false abort.
func watchMongodStall(ctx context.Context, sampler mongodStallSampler, stalled chan<- struct{}) {
	last, err := sampler()
	if err != nil {
		tracelog.WarningLogger.Printf("mongod progress watchdog unavailable, wedged detection disabled: %v", err)
		return
	}

	ticker := time.NewTicker(mongodProgressSampleInterval)
	defer ticker.Stop()

	idle := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		current, err := sampler()
		if err != nil {
			// The exit channel owns process termination reporting; a failed
			// sample here usually means the process is already gone.
			return
		}
		if current > last {
			last = current
			idle = 0
			continue
		}
		idle++
		if idle >= mongodProgressStallRounds {
			tracelog.WarningLogger.Printf(
				"mongod made no CPU or IO progress for %s, treating it as wedged",
				time.Duration(idle)*mongodProgressSampleInterval)
			close(stalled)
			return
		}
	}
}

func mongodWedgedError() error {
	return errors.Errorf(
		"mongod appears wedged: no CPU or IO progress for %s while waiting for it to accept connections",
		time.Duration(mongodProgressStallRounds)*mongodProgressSampleInterval)
}

func mongodExitedBeforeAcceptingConnections(exitStatus func() error) error {
	exitErr := exitStatus()
	if exitErr == nil {
		return errors.New("mongod exited cleanly before wal-g could connect")
	}
	return errors.Wrap(exitErr, "mongod exited before accepting connections")
}
