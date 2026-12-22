package internal

import (
	"fmt"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/wal-g/tracelog"
	conf "github.com/wal-g/wal-g/internal/config"
)

// All deletion plans and reference sorts in this process share one budget.
// Files have a single writer and are append-only until reopened for reading.
var deletionTempBytes atomic.Int64

type deletionTempFile struct {
	*os.File
	path  string
	limit int64
	size  int64
}

func newDeletionTempFile(pattern string) (*deletionTempFile, error) {
	var limit int64
	if value, ok := conf.GetSetting(conf.DeleteTempFileLimit); ok {
		var err error
		limit, err = strconv.ParseInt(value, 10, 64)
		if err != nil || limit < 0 {
			return nil, fmt.Errorf("%s must be a non-negative integer number of bytes", conf.DeleteTempFileLimit)
		}
	}
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return nil, err
	}
	return &deletionTempFile{File: f, path: f.Name(), limit: limit}, nil
}

func (f *deletionTempFile) Write(p []byte) (int, error) {
	if f.limit == 0 {
		return f.File.Write(p)
	}
	request := int64(len(p))
	for {
		used := deletionTempBytes.Load()
		if request > f.limit-used {
			return 0, fmt.Errorf("%s exceeded (limit %d bytes, used %d, requested %d)", conf.DeleteTempFileLimit, f.limit, used, request)
		}
		if deletionTempBytes.CompareAndSwap(used, used+request) {
			break
		}
	}
	n, err := f.File.Write(p)
	f.size += int64(n)
	if n < len(p) {
		deletionTempBytes.Add(int64(n) - request)
	}
	return n, err
}

func (f *deletionTempFile) Close() error {
	if f.File == nil {
		return nil
	}
	err := f.File.Close()
	f.File = nil
	return err
}

func (f *deletionTempFile) remove() {
	if f.path == "" {
		return
	}
	if err := f.Close(); err != nil {
		tracelog.WarningLogger.Printf("Closing deletion temporary file: %v", err)
	}
	if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
		tracelog.WarningLogger.Printf("Removing deletion temporary file: %v", err)
		return
	}
	deletionTempBytes.Add(-f.size)
	f.path = ""
}
