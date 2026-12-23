package pgbackrest

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func HandleWalFetch(ctx context.Context, folder storage.Folder, stanza string, walFileName string, location string) error {
	archiveName, err := GetArchiveName(ctx, folder, stanza)
	if err != nil {
		return err
	}

	return FetchArchiveWAL(ctx, folder, stanza, *archiveName, walFileName, location)
}

var archiveIDPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?-[0-9]+$`)
var archiveFilePattern = regexp.MustCompile(`^([[:xdigit:]]{8}\.history|[[:xdigit:]]{24}(\.[[:xdigit:]]{8}\.backup)?)$`)

// FetchArchiveWAL addresses the database generation recorded in the backup, not the
// current generation of a stanza which might have been upgraded since then.
func FetchArchiveWAL(ctx context.Context, folder storage.Folder, stanza, archiveName, walFileName, location string) error {
	if !archiveIDPattern.MatchString(archiveName) || !archiveFilePattern.MatchString(walFileName) {
		return fmt.Errorf("invalid pgBackRest archive ID or WAL filename: %q, %q", archiveName, walFileName)
	}
	archiveFolder := folder.GetSubFolder(WalArchivePath).GetSubFolder(stanza).GetSubFolder(archiveName)
	if strings.HasSuffix(walFileName, ".history") {
		return internal.DownloadFileTo(ctx, internal.NewFolderReader(archiveFolder), walFileName, location)
	}

	subdirectoryName := walFileName[0:16]
	walFolder := archiveFolder.GetSubFolder(subdirectoryName)
	if strings.HasSuffix(walFileName, ".backup") {
		return internal.DownloadFileTo(ctx, internal.NewFolderReader(walFolder), walFileName, location)
	}
	fileList, _, err := walFolder.ListFolder(ctx)
	if err != nil {
		return err
	}

	var match string
	for _, file := range fileList {
		fileName := file.GetName()
		if strings.HasPrefix(fileName, walFileName+"-") {
			if match != "" {
				return fmt.Errorf("multiple archive objects for %s", walFileName)
			}
			match = strings.TrimSuffix(fileName, filepath.Ext(fileName))
		}
	}
	if match != "" {
		return internal.DownloadFileTo(ctx, internal.NewFolderReader(walFolder), match, location)
	}

	return errors.New("File " + walFileName + " not found in storage")
}
