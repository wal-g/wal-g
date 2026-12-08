package gp

import (
	"fmt"
	"path/filepath"

	"github.com/spf13/cobra"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres/pgbackrest"
)

func init() {
	group := &cobra.Command{Use: "pgbackrest", Short: "Restore a Greenplum component from a shared pgBackRest repository"}
	for _, spec := range []struct {
		use   string
		nargs int
	}{
		{"backup-fetch STANZA FULL-LABEL NEW-DATADIR", 3},
		{"wal-fetch STANZA ARCHIVE-ID WAL-FILE DESTINATION", 4},
	} {
		group.AddCommand(&cobra.Command{
			Use: spec.use, Args: cobra.ExactArgs(spec.nargs),
			RunE: func(cmd *cobra.Command, args []string) error {
				if !filepath.IsLocal(args[0]) || filepath.Base(args[0]) != args[0] || args[0] == "." {
					return fmt.Errorf("invalid stanza %q", args[0])
				}
				st, err := internal.ConfigureStorage(cmd.Context())
				if err != nil {
					return err
				}
				if cmd.Name() == "backup-fetch" {
					return pgbackrest.RestoreFull(cmd.Context(), st.RootFolder(), args[0], args[1], args[2])
				}
				return pgbackrest.FetchArchiveWAL(cmd.Context(), st.RootFolder(), args[0], args[1], args[2], args[3])
			},
		})
	}
	cmd.AddCommand(group)
}
