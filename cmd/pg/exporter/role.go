package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	roleCheckApplicationName = "walg-exporter"
	maxRoleCheckTimeout      = 5 * time.Second
	isInRecoveryQuery        = "SELECT pg_catalog.pg_is_in_recovery()"
)

// RoleChecker reports whether the PostgreSQL instance next to the exporter is a primary.
type RoleChecker interface {
	IsPrimary(ctx context.Context) (bool, error)
}

// roleCheckError tells a failed connection apart from a failed query.
type roleCheckError struct {
	kind string // "connection_failed" or "query_failed"
	err  error
}

func (e *roleCheckError) Error() string { return e.err.Error() }
func (e *roleCheckError) Unwrap() error { return e.err }

// roleCheckErrorType returns the error_type label for a failed role check.
func roleCheckErrorType(err error) string {
	var rcErr *roleCheckError
	if errors.As(err, &rcErr) {
		return rcErr.kind
	}
	return "query_failed"
}

// pgRoleChecker opens a short-lived connection for every check and runs pg_is_in_recovery().
type pgRoleChecker struct {
	dsn     string
	timeout time.Duration
}

// newPgRoleChecker validates the connection string once so that a malformed DSN fails at startup.
// An empty DSN uses the libpq environment (PGHOST, PGPORT, PGUSER, PGPASSFILE, ...).
func newPgRoleChecker(dsn string, timeout time.Duration) (*pgRoleChecker, error) {
	if _, err := pgconn.ParseConfig(dsn); err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL connection string: %w", err)
	}
	return &pgRoleChecker{dsn: dsn, timeout: timeout}, nil
}

// roleCheckTimeout bounds a single check so it cannot overrun the check interval.
func roleCheckTimeout(interval time.Duration) time.Duration {
	return min(maxRoleCheckTimeout, interval)
}

func (c *pgRoleChecker) IsPrimary(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// Parse on every check so that changes to the environment or the password file are observed.
	config, err := pgconn.ParseConfig(c.dsn)
	if err != nil {
		return false, &roleCheckError{kind: "connection_failed", err: fmt.Errorf("parse config: %w", err)}
	}
	if _, ok := config.RuntimeParams["application_name"]; !ok {
		config.RuntimeParams["application_name"] = roleCheckApplicationName
	}

	conn, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return false, &roleCheckError{kind: "connection_failed", err: fmt.Errorf("connect: %w", err)}
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	}()

	results, err := conn.Exec(ctx, isInRecoveryQuery).ReadAll()
	if err != nil {
		return false, &roleCheckError{kind: "query_failed", err: fmt.Errorf("query: %w", err)}
	}
	inRecovery, err := parseInRecovery(results)
	if err != nil {
		return false, &roleCheckError{kind: "query_failed", err: fmt.Errorf("query: %w", err)}
	}
	return !inRecovery, nil
}

func parseInRecovery(results []*pgconn.Result) (bool, error) {
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 1 {
		return false, errors.New("unexpected result shape for pg_is_in_recovery()")
	}
	switch value := string(results[0].Rows[0][0]); value {
	case "t":
		return true, nil
	case "f":
		return false, nil
	default:
		return false, fmt.Errorf("unexpected pg_is_in_recovery() value %q", value)
	}
}

// roleGate runs the active work only while the checker reports a primary.
// A failed check counts as "not primary", so the role being unknown keeps the exporter idle.
type roleGate struct {
	logger   *slog.Logger
	checker  RoleChecker
	interval time.Duration
	// run performs the active work. It must return only after ctx is done and the work has stopped.
	run func(ctx context.Context)
	// onError is called for every failed check.
	onError func(err error)

	lastRole string // last logged role
	lastErr  string // last logged check error, "" after a successful check
}

// Run checks the role immediately and then every interval, starting and stopping run accordingly.
// It returns after ctx is done and run has returned.
func (g *roleGate) Run(ctx context.Context) {
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()

	var stop func() // non-nil while run is active
	defer func() {
		if stop != nil {
			stop()
		}
	}()

	for {
		primary, err := g.checker.IsPrimary(ctx)
		if ctx.Err() != nil {
			return
		}

		wantActive := g.observe(primary, err) == "primary"
		switch {
		case wantActive && stop == nil:
			g.logger.Info("Starting wal-g scrapes")
			stop = g.start(ctx)
		case !wantActive && stop != nil:
			g.logger.Info("Stopping wal-g scrapes; exporter idle")
			stop()
			stop = nil
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// observe records the outcome of a check and returns the role: "primary", "replica" or "unknown".
// It logs role changes, and each distinct failure once, so a node whose database is down does not log every interval.
func (g *roleGate) observe(primary bool, err error) string {
	role := "replica"
	switch {
	case err != nil:
		role = "unknown"
		if g.onError != nil {
			g.onError(err)
		}
		if err.Error() != g.lastErr {
			g.logger.Warn("PostgreSQL role check failed; exporter stays idle", "error", err)
			g.lastErr = err.Error()
		}
	case primary:
		role = "primary"
	}
	if err == nil {
		g.lastErr = ""
	}
	if role != g.lastRole {
		g.logger.Info("PostgreSQL role changed", "role", role, "previous", g.lastRole)
		g.lastRole = role
	}
	return role
}

// start launches run in its own goroutine and returns a function that cancels it and waits for it to return.
func (g *roleGate) start(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}
