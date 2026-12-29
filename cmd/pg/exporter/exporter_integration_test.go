package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
)

const exporterBinary = "./walg-exporter-test"

// TestMain handles building the binary and cleanup.
func TestMain(m *testing.M) {
	// Build the exporter binary for testing
	buildCmd := exec.Command("go", "build", "-o", exporterBinary, ".")
	if err := buildCmd.Run(); err != nil {
		fmt.Printf("Failed to build exporter binary: %v\n", err)
		os.Exit(1)
	}

	// Make mock script executable
	if err := os.Chmod("./mock-wal-g.sh", 0755); err != nil {
		fmt.Printf("Failed to make mock script executable: %v\n", err)
		os.Exit(1)
	}

	// Run tests
	code := m.Run()

	// Cleanup
	os.Remove(exporterBinary)

	os.Exit(code)
}

// runExporter starts the exporter on a free port and returns its metrics URL.
// A fixed port could be answered by an exporter left over from an interrupted
// run (it runs in its own process group, so Ctrl-C does not reach it).
// libpq variables (PG*) are not inherited, so the role check only sees what the test configures.
func runExporter(t *testing.T, mockWalgPath string, env []string, extraArgs ...string) (metricsURL string, stop func()) {
	listenAddress := freeAddress(t)

	ctx, cancelFunc := context.WithCancel(t.Context())

	args := []string{
		"-web.listen-address", listenAddress,
		"-walg.path", mockWalgPath,
		"-backup-list.scrape-interval", "2s", // Fast interval for testing
		"-wal-verify.scrape-interval", "2s",
		"-storage-check.scrape-interval", "2s",
	}
	args = append(args, extraArgs...)

	cmd := exec.CommandContext(ctx, exporterBinary, args...)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "PG") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // To kill the whole process group

	err := cmd.Start()
	require.NoError(t, err, "Failed to start exporter process")

	return "http://" + listenAddress + "/metrics", func() {
		// Kill the process group to ensure the exporter and any children are terminated
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		cancelFunc()
		_ = cmd.Wait() // Wait for the process to exit
	}
}

// freeAddress returns a 127.0.0.1 address with a port that nothing listens on.
func freeAddress(t *testing.T) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// waitForMetrics polls the metrics endpoint until one scrape contains all the
// named metric families, and returns that scrape. The exporter fills metrics
// asynchronously after start, so a fixed sleep is not enough.
func waitForMetrics(t *testing.T, metricsURL string, names ...string) map[string]*dto.MetricFamily {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		families, err := scrapeMetrics(metricsURL)
		var missing []string
		for _, name := range names {
			if families[name] == nil {
				missing = append(missing, name)
			}
		}
		if err == nil && len(missing) == 0 {
			return families
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics %v not exported (last error: %v)", missing, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func scrapeMetrics(metricsURL string) (map[string]*dto.MetricFamily, error) {
	resp, err := http.Get(metricsURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %s", resp.Status)
	}
	// Initialize the parser with the Legacy validation scheme
	parser := expfmt.NewTextParser(model.LegacyValidation)
	return parser.TextToMetricFamilies(resp.Body)
}

// findMetric returns the series of a metric family that has the given label
// value. It fails the test if the family or the series is missing, so an
// assertion cannot pass just because the series it checks was not exported.
func findMetric(t *testing.T, families map[string]*dto.MetricFamily, family, label, value string) *dto.Metric {
	t.Helper()
	metricFamily := families[family]
	require.NotNil(t, metricFamily, "metric family %s not found", family)
	for _, m := range metricFamily.GetMetric() {
		if labelValue(m, label) == value {
			return m
		}
	}
	require.FailNow(t, "series not found", "%s{%s=%q}", family, label, value)
	return nil
}

func labelValue(m *dto.Metric, name string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

func TestBackupMetricsIntegration(t *testing.T) {
	// Setup: Run the exporter with the mock wal-g script
	metricsURL, stop := runExporter(t, "./mock-wal-g.sh", nil)
	defer stop()

	metricFamilies := waitForMetrics(t, metricsURL, "walg_backups")

	// Without -pg.primary-only the exporter is always active
	require.Equal(t, 1.0, metricFamilies["walg_exporter_active"].GetMetric()[0].GetGauge().GetValue())

	// Check for walg_backups count
	require.Equal(t, 7.0, findMetric(t, metricFamilies, "walg_backups", "backup_type", "full").GetGauge().GetValue(),
		"Expected 7 full backups")
	require.Equal(t, 4.0, findMetric(t, metricFamilies, "walg_backups", "backup_type", "delta").GetGauge().GetValue(),
		"Expected 4 delta backups")

	// Check walg_orphaned_backups: every delta backup in testdata reaches a full backup
	orphanedMetric := metricFamilies["walg_orphaned_backups"]
	require.NotNil(t, orphanedMetric)
	require.Equal(t, 0.0, orphanedMetric.GetMetric()[0].GetGauge().GetValue(), "Expected no orphaned backups")

	// Check for a specific backup's compressed size
	require.Equal(t, 927914660.0,
		findMetric(t, metricFamilies, "walg_backup_compressed_size_bytes", "backup_name",
			"base_000000430000038500000003").GetGauge().GetValue(),
		"Incorrect compressed size for full backup")
	require.Equal(t, 209052691.0,
		findMetric(t, metricFamilies, "walg_backup_compressed_size_bytes", "backup_name",
			"base_0000004300000388000000BB_D_0000004300000388000000AC").GetGauge().GetValue(),
		"Incorrect compressed size for delta backup")

	// Check for walg_backup_info with delta_origin, hostname and LSN formatting
	fullInfo := findMetric(t, metricFamilies, "walg_backup_info", "backup_name", "base_000000430000038500000003")
	require.Equal(t, "385/30025B8", labelValue(fullInfo, "start_lsn"), "Incorrect start_lsn for full backup")
	require.Equal(t, "base_0000004300000388000000AC_D_000000430000038500000003",
		labelValue(findMetric(t, metricFamilies, "walg_backup_info", "backup_name",
			"base_0000004300000388000000BB_D_0000004300000388000000AC"), "delta_origin"),
		"Incorrect delta_origin for delta backup")
	require.Equal(t, "base_000000430000038500000003",
		labelValue(findMetric(t, metricFamilies, "walg_backup_info", "backup_name",
			"base_0000004300000388000000AC_D_000000430000038500000003"), "delta_origin"),
		"Incorrect delta_origin for delta backup")
	for _, m := range metricFamilies["walg_backup_info"].GetMetric() {
		require.Equal(t, "superpg", labelValue(m, "hostname"),
			"Incorrect hostname for backup %s", labelValue(m, "backup_name"))
	}
}

func TestWalVerifyMetricsIntegration(t *testing.T) {
	// Setup: Run the exporter with the mock wal-g script
	metricsURL, stop := runExporter(t, "./mock-wal-g.sh", nil)
	defer stop()

	metricFamilies := waitForMetrics(t, metricsURL, "walg_wal_verify_status")

	// Check walg_wal_integrity_status
	require.Equal(t, 0.0, findMetric(t, metricFamilies, "walg_wal_integrity_status", "timeline_id", "67").GetGauge().GetValue(),
		"Expected timeline 67 to be MISSING (0)")
	require.Equal(t, 1.0, findMetric(t, metricFamilies, "walg_wal_integrity_status", "timeline_id", "68").GetGauge().GetValue(),
		"Expected timeline 68 to be FOUND (1)")

	// Check walg_wal_verify_status
	require.Equal(t, 0.0, findMetric(t, metricFamilies, "walg_wal_verify_status", "operation", "integrity").GetGauge().GetValue(),
		"Expected integrity to be FAILURE (0)")
	require.Equal(t, 1.0, findMetric(t, metricFamilies, "walg_wal_verify_status", "operation", "timeline").GetGauge().GetValue(),
		"Expected timeline to be OK (1)")
}

// TestHungCommandDoesNotStallOtherScrapes checks that a wal-g command that
// never returns is killed after its scrape interval. The scrape loop runs the
// commands one at a time, so without a timeout wal-verify would never run.
func TestHungCommandDoesNotStallOtherScrapes(t *testing.T) {
	metricsURL, stop := runExporter(t, "./mock-wal-g.sh", []string{"MOCK_WALG_HANG=backup-list"})
	defer stop()

	metricFamilies := waitForMetrics(t, metricsURL, "walg_wal_verify_status")

	backupListErrors := findMetric(t, metricFamilies, "walg_errors_total", "operation", "backup-list")
	require.GreaterOrEqual(t, backupListErrors.GetCounter().GetValue(), 1.0, "Expected the hung backup-list to be counted as an error")
}

// TestScrapeTimeoutFlags checks that each scrape is killed after its own timeout, not after its interval:
// the 1m intervals are longer than waitForMetrics waits.
func TestScrapeTimeoutFlags(t *testing.T) {
	for _, tt := range []struct{ command, scrape string }{
		{"st", "storage-check"},
		{"backup-list", "backup-list"},
		{"wal-verify", "wal-verify"},
	} {
		t.Run(tt.scrape, func(t *testing.T) {
			metricsURL, stop := runExporter(t, "./mock-wal-g.sh", []string{"MOCK_WALG_HANG=" + tt.command},
				"-"+tt.scrape+".scrape-interval", "1m",
				"-"+tt.scrape+".scrape-timeout", "1s",
			)
			defer stop()

			metricFamilies := waitForMetrics(t, metricsURL, "walg_errors_total")
			findMetric(t, metricFamilies, "walg_errors_total", "operation", tt.scrape)

			if tt.scrape == "storage-check" {
				require.Equal(t, 0.0, metricFamilies["walg_storage_up"].GetMetric()[0].GetGauge().GetValue())
				require.Less(t, metricFamilies["walg_storage_latency_seconds"].GetMetric()[0].GetGauge().GetValue(), 4.0,
					"the storage check must use the 1s timeout, not the default")
			}
		})
	}
}

func TestNonPositiveScrapeTimeoutIsRejected(t *testing.T) {
	for _, scrape := range []string{"storage-check", "backup-list", "wal-verify"} {
		t.Run(scrape, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			output, err := exec.CommandContext(ctx, exporterBinary,
				"-web.listen-address", freeAddress(t), "-"+scrape+".scrape-timeout", "0s").CombinedOutput()

			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr)
			require.Equal(t, 1, exitErr.ExitCode())
			require.Contains(t, string(output), "-"+scrape+".scrape-timeout must be positive")
		})
	}
}

// TestPrimaryOnlyStartsIdleWhenRoleUnknown checks that with -pg.primary-only an exporter whose
// PostgreSQL cannot be reached stays idle: it runs no wal-g command and exports no storage metrics.
func TestPrimaryOnlyStartsIdleWhenRoleUnknown(t *testing.T) {
	host, port, err := net.SplitHostPort(freeAddress(t)) // nothing listens there: the role is unknown
	require.NoError(t, err)

	callLog := filepath.Join(t.TempDir(), "walg-calls.log")
	metricsURL, stop := runExporter(t, "./mock-wal-g.sh", []string{"MOCK_WALG_CALL_LOG=" + callLog},
		"-pg.primary-only",
		"-pg.dsn", fmt.Sprintf("host=%s port=%s user=walg dbname=postgres sslmode=disable connect_timeout=1", host, port),
		"-pg.role-check-interval", "1s",
	)
	defer stop()

	// Wait until at least two role checks have failed.
	var metricFamilies map[string]*dto.MetricFamily
	require.Eventually(t, func() bool {
		families, err := scrapeMetrics(metricsURL)
		if err != nil || families["walg_errors_total"] == nil {
			return false
		}
		for _, m := range families["walg_errors_total"].GetMetric() {
			if labelValue(m, "operation") == "role-check" && m.GetCounter().GetValue() >= 2 {
				metricFamilies = families
				return true
			}
		}
		return false
	}, 30*time.Second, 100*time.Millisecond, "role-check failures were not counted")

	roleCheckErrors := findMetric(t, metricFamilies, "walg_errors_total", "operation", "role-check")
	require.Equal(t, "connection_failed", labelValue(roleCheckErrors, "error_type"))

	require.Equal(t, 0.0, metricFamilies["walg_exporter_active"].GetMetric()[0].GetGauge().GetValue(), "exporter must be idle")
	for _, name := range []string{"walg_storage_up", "walg_backups", "walg_backup_info", "walg_pitr_window_seconds", "walg_wal_verify_status"} {
		require.NotContains(t, metricFamilies, name, "idle exporter must not export %s", name)
	}

	_, err = os.Stat(callLog)
	require.ErrorIs(t, err, os.ErrNotExist, "idle exporter must not run wal-g")
}
