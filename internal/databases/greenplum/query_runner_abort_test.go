package greenplum

import (
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/databases/postgres"
)

// serveStopBackupErrors accepts one connection and fails every pg_stop_backup query
func serveStopBackupErrors(listener net.Listener) error {
	conn, err := listener.Accept()
	if err != nil {
		return err
	}
	defer conn.Close()
	backend := pgproto3.NewBackend(conn, conn)
	if _, err = backend.ReceiveStartupMessage(); err != nil {
		return err
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	for {
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err = backend.Flush(); err != nil {
			return err
		}
		msg, err := backend.Receive()
		if err != nil {
			return err
		}
		query, ok := msg.(*pgproto3.Query)
		switch {
		case !ok:
			return nil
		case strings.Contains(query.String, "gp_dist_random"):
			backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "segment failure"})
		case strings.Contains(query.String, "pg_stop_backup"):
			backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "master failure"})
		default:
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SET")})
		}
	}
}

func TestAbortBackupReportsEveryFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	served := make(chan error, 1)
	go func() { served <- serveStopBackupErrors(listener) }()

	conn, err := pgx.Connect(t.Context(), "postgres://walg@"+listener.Addr().String()+"/postgres?sslmode=disable")
	require.NoError(t, err)
	runner := &GpQueryRunner{PgQueryRunner: &postgres.PgQueryRunner{Connection: conn}}
	err = runner.AbortBackup(t.Context())
	require.ErrorContains(t, err, "segment failure")
	require.ErrorContains(t, err, "master failure")
	require.NoError(t, conn.Close(t.Context()))
	require.NoError(t, <-served)
}
