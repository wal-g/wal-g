//go:build linux
// +build linux

package binary

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// errInvalidProcStat marks an unparsable /proc/<pid>/stat; treated as
// "watchdog unavailable" by the caller.
var errInvalidProcStat = errors.New("invalid proc stat format")

// procStatCPUTime parses the process's own CPU time (utime+stime, in clock
// ticks) out of a /proc/<pid>/stat line.
func procStatCPUTime(stat string) (uint64, error) {
	// Skip pid and comm (parenthesized, may itself contain ')' and spaces;
	// the kernel escapes neither, so anchor on the last ')').
	commEnd := strings.LastIndexByte(stat, ')')
	if commEnd < 0 || commEnd+2 >= len(stat) {
		commEnd = strings.IndexByte(stat, ' ')
		if commEnd < 0 {
			return 0, errInvalidProcStat
		}
	}
	fields := strings.Fields(stat[commEnd+2:])
	// fields[0] is state; utime is stat field 14, stime field 15, so the
	// slice needs at least 13 fields (offset 12 for stime).
	if len(fields) < 13 {
		return 0, errInvalidProcStat
	}
	utime, err := strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return 0, err
	}
	stime, err := strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return 0, err
	}
	return utime + stime, nil
}

// sampleMongodProc reads a monotonic aggregate of mongod CPU (proc stat) and
// block IO (proc io) counters for pid from procfs; only deltas between samples
// are meaningful. IO counters require the same privileges that wal-g already
// needs to run mongod on the dbPath. Returns an error when the process is gone
// (the caller checks the done channel).
func sampleMongodProc(pid int) (uint64, error) {
	var activity uint64

	statBytes, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	cpuTime, err := procStatCPUTime(string(statBytes))
	if err != nil {
		return 0, err
	}
	activity += cpuTime

	ioBytes, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/io")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(ioBytes), "\n") {
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		counter, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err != nil {
			continue
		}
		if key == "read_bytes" || key == "write_bytes" {
			activity += counter
		}
	}

	return activity, nil
}

// mongodDeathSignal asks the kernel to SIGKILL the child when its parent dies,
// so a wal-g killed from outside (salt timeout, OOM killer) cannot orphan a
// mongod holding the WiredTiger lock on the dbPath.
func mongodDeathSignal() syscall.Signal {
	return syscall.SIGKILL
}

// setDeathSignal installs the parent-death signal on the spawned mongod.
func (mongodProcess *MongodProcess) setDeathSignal() {
	if mongodProcess.cmd.SysProcAttr == nil {
		mongodProcess.cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	mongodProcess.cmd.SysProcAttr.Pdeathsig = mongodDeathSignal()
}
