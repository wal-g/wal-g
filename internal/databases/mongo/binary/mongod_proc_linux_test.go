//go:build linux
// +build linux

package binary

import (
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestProcStatCpuTimeParsesOwnCpuFields pins the stat-field offsets against a
// hardcoded proc(5) line: utime(14)+stime(15) must be picked, and
// cutime(16)+cstime(17) must NOT be picked. Layout after the comm paren:
// fields[0]=state(3) ... fields[11]=utime(14), fields[12]=stime(15),
// fields[13]=cutime(16), fields[14]=cstime(17).
func TestProcStatCpuTimeParsesOwnCpuFields(t *testing.T) {
	const stat = "12345 (mongod (work)er) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17"
	// After the comm paren: fields[0]=S .. fields[11]=11 (utime), fields[12]=12
	// (stime), fields[13]=13 (cutime), fields[14]=14 (cstime).
	cpuTime, err := procStatCPUTime(stat)
	require.NoError(t, err)
	require.Equal(t, uint64(11+12), cpuTime, "must read utime+stime (23), not cutime+cstime (27)")
	// And the reaped-children counters must not be included.
	require.NotEqual(t, uint64(13+14), cpuTime, "cutime+cstime must not be sampled")
}

// TestProcStatCpuTimeRejectsShortLine checks the length guard: without the
// 13th field after the comm paren, stime is absent and the line is invalid.
func TestProcStatCpuTimeRejectsShortLine(t *testing.T) {
	_, err := procStatCPUTime("1 (x) S 1 2 3 4 5 6 7 8 9 10 11")
	require.ErrorIs(t, err, errInvalidProcStat)
}

// TestSampleMongodProcReadsWorkingProcess exercises the procfs sampler against
// a real child process: counters must become readable, nonzero and strictly
// increasing while the process does CPU and IO work. This is the exact signal
// the wedged watchdog relies on. Counters advance in scheduler ticks (10ms)
// and writeback batching, so the test polls until both properties hold.
func TestSampleMongodProcReadsWorkingProcess(t *testing.T) {
	dir := t.TempDir()
	payload := filepath.Join(dir, "payload")
	// A busy child writing to a tmpfile: guaranteed utime and write_bytes growth.
	cmd := exec.Command("bash", "-c", "i=0; while true; do echo $i >> "+payload+"; i=$((i+1)); done")
	require.NoError(t, cmd.Start())
	defer func() { _ = cmd.Process.Kill() }()

	pid := cmd.Process.Pid
	var before uint64
	for attempt := 0; attempt < 500; attempt++ {
		sample, err := sampleMongodProc(pid)
		require.NoError(t, err)
		if sample > 0 {
			before = sample
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.NotZero(t, before, "a busy child must show nonzero CPU or IO counters")

	// The child keeps working; a later sample must observe progress.
	var after uint64
	for attempt := 0; attempt < 500 && after <= before; attempt++ {
		sample, err := sampleMongodProc(pid)
		require.NoError(t, err)
		after = sample
		time.Sleep(5 * time.Millisecond)
	}
	require.Greater(t, after, before, "sampler must observe CPU/IO progress of the busy child")
}

// TestSampleMongodProcReadsCpuOnlyChild is the wedged-watchdog regression: a
// child that burns CPU but does no block IO of its own must still show
// growth. The earlier implementation read cutime/cstime instead of
// utime/stime, so a childless busy process never showed progress and the
// watchdog could misjudge a live recovery as wedged.
func TestSampleMongodProcReadsCpuOnlyChild(t *testing.T) {
	// CPU-only busy loop: no children of its own, no file IO.
	cmd := exec.Command("bash", "-c", "i=0; while true; do i=$((i+1)); done")
	require.NoError(t, cmd.Start())
	defer func() { _ = cmd.Process.Kill() }()

	pid := cmd.Process.Pid
	before, err := sampleMongodProc(pid)
	require.NoError(t, err)

	// Counters advance in scheduler ticks (10ms), so poll until growth shows.
	var after uint64
	for attempt := 0; attempt < 500 && after <= before; attempt++ {
		after, err = sampleMongodProc(pid)
		require.NoError(t, err)
		time.Sleep(10 * time.Millisecond)
	}
	require.Greater(t, after, before, "a CPU-busy child without block IO must show sampler progress")
}

// TestSampleMongodProcReportsGoneProcess checks the process-exit path used by
// the watchdog: sampling a reaped PID must return an error instead of zero
// progress, so the exit channel stays the only reporter of process death.
func TestSampleMongodProcReportsGoneProcess(t *testing.T) {
	// Spawn and reap a process, then sample its PID.
	proc := exec.Command("true")
	require.NoError(t, proc.Start())
	require.NoError(t, proc.Wait())

	_, err := sampleMongodProc(proc.Process.Pid)
	require.Error(t, err)
}

// TestSetDeathSignalInstallsPdeathsig verifies the kernel parent-death signal
// is requested for the spawned mongod: the kernel then SIGKILLs the child when
// its parent dies, so an externally killed wal-g (salt timeout, OOM killer)
// cannot orphan a mongod holding the WiredTiger lock on the dbPath.
func TestSetDeathSignalInstallsPdeathsig(t *testing.T) {
	process := Mongod(t.TempDir())
	_, err := process.Start(t.Context())
	if err == nil {
		// A mongod binary exists in this environment: verify the real wiring.
		defer process.Close()
		require.NotNil(t, process.cmd.SysProcAttr)
		require.Equal(t, syscall.SIGKILL, process.cmd.SysProcAttr.Pdeathsig)
		return
	}

	// No mongod available (ordinary dev box): check the wiring on a raw command.
	cmd := exec.Command("true")
	process.cmd = cmd
	process.setDeathSignal()
	require.NotNil(t, cmd.SysProcAttr)
	require.Equal(t, syscall.SIGKILL, cmd.SysProcAttr.Pdeathsig)
}
