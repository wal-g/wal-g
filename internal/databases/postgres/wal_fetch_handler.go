package postgres

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/utility"
)

// Tests replace these to simulate a prefetch directory on another filesystem.
var (
	renameFile     = os.Rename
	copyPrefetched = copyPrefetchedFile
)

type InvalidWalFileMagicError struct {
	error
}

func newInvalidWalFileMagicError() InvalidWalFileMagicError {
	return InvalidWalFileMagicError{errors.New("WAL-G: WAL file magic is invalid ")}
}

func (err InvalidWalFileMagicError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

// TODO : unit tests
// HandleWALFetch is invoked to perform wal-g wal-fetch
func HandleWALFetch(ctx context.Context,
	baseReader internal.StorageFolderReader, walFileName string, location string, prefetcher WalPrefetcher) error {
	tracelog.DebugLogger.Printf("HandleWALFetch in folder with walFileName=%s, location=%s)\n", walFileName, location)
	reader := baseReader.SubFolder(utility.WalPath)
	location = utility.ResolveSymlink(location)
	defer prefetcher.Prefetch(ctx, baseReader, walFileName, location)

	_, _, running, prefetched := getPrefetchLocations(path.Dir(location), walFileName)
	tracelog.DebugLogger.Printf("Going to check prefetch in %s", prefetched)
	seenSize := int64(-1)

	sizeStallInterations := 0
	maxSizeStallTerations := 100
	for {
		if stat, err := os.Stat(prefetched); err == nil {
			if stat.Size() != int64(WalSegmentSize) {
				tracelog.ErrorLogger.Printf("Prefetch error: wrong file size of prefetched file %s: %d", prefetched, stat.Size())
				break
			}

			err = renameFile(prefetched, location)
			if isCrossDeviceError(err) {
				err = copyPrefetched(prefetched, location)
				if err != nil {
					tracelog.ErrorLogger.Printf("Prefetch error: could not copy %s to %s: %v", prefetched, location, err)
					_ = os.Remove(location)
					break
				}
				_ = os.Remove(prefetched)
			} else if err != nil {
				return err
			}

			err := checkWALFileMagic(location)
			if err != nil {
				tracelog.ErrorLogger.Printf("Prefetched file %s contain errors: %v", location, err)
				_ = os.Remove(location)
				break
			}

			tracelog.DebugLogger.Printf("Successful prefetch for file %s", walFileName)
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}

		// We have race condition here, if running is renamed here, but it's OK

		if runStat, err := os.Stat(running); err == nil {
			observedSize := runStat.Size() // If there is no progress in 200 ms (100 iterations for 2ms)- start downloading myself
			if observedSize <= seenSize {
				sizeStallInterations++
				if sizeStallInterations >= maxSizeStallTerations {
					defer func() {
						_ = os.Remove(running) // we try to clean up and ignore here any error
						_ = os.Remove(prefetched)
					}()
					break
				}
			} else {
				sizeStallInterations = 0
				seenSize = observedSize
			}
		} else if os.IsNotExist(err) {
			break // Normal startup path
		} else {
			// Abnormal path. Permission denied etc.
			tracelog.ErrorLogger.Printf("Prefetch file %s attempt erroneous: %v", location, err)
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	tracelog.DebugLogger.Printf("Statring external storage download for file %s at %v", walFileName, time.Now())
	return internal.DownloadFileTo(ctx, reader, walFileName, location)
}

func checkWALFileMagic(prefetched string) error {
	file, err := os.Open(prefetched)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(file, "")
	magic := make([]byte, 4)
	_, err = file.Read(magic)
	if err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(magic) < 0xD061 {
		return newInvalidWalFileMagicError()
	}

	return nil
}

func copyPrefetchedFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(in, "")
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	_, err = utility.FastCopy(out, in)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	return err
}
