package pg

import (
	"context"

	"github.com/spf13/cobra"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

const pgbackrestCommandDescription = "Interact with pgbackrest backups (beta)"

// defaultPgBackRestStanza is applied only by pgbackrest commands.
// It is not a process-wide default, so backup-push and other commands
// do not publish PGBACKREST_STANZA into the environment.
const defaultPgBackRestStanza = "main"

var pgbackrestCmd = &cobra.Command{
	Use:   "pgbackrest",
	Short: pgbackrestCommandDescription,
}

func init() {
	Cmd.AddCommand(pgbackrestCmd)
}

func resolvePgBackRestStanza() string {
	if configured, isSet := conf.GetSetting(conf.PgBackRestStanza); isSet && configured != "" {
		return configured
	}
	return defaultPgBackRestStanza
}

func configurePgbackrestSettings(ctx context.Context) (folder storage.Folder, stanza string) {
	st, err := internal.ConfigureStorage(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	return st.RootFolder(), resolvePgBackRestStanza()
}
