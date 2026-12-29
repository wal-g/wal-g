package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// walgWaitDelay bounds how long a canceled wal-g command may keep its output open, e.g. when -walg.path is a
// wrapper script whose child outlives it.
const walgWaitDelay = 5 * time.Second

// WalgExporter implements the Prometheus Collector interface
type WalgExporter struct {
	logger         *slog.Logger // Added structured logger instance
	walgPath       string
	walgConfigPath string

	// mu is held while metric vectors are reset and refilled, so that Collect
	// never exports a partial set.
	mu sync.RWMutex

	// Interval and timeout of each scrape
	backupScrape  ScrapeConfig
	verifyScrape  ScrapeConfig
	storageScrape ScrapeConfig

	// Primary-only mode: scrape only while roleChecker reports a primary. nil disables the check.
	roleChecker       RoleChecker
	roleCheckInterval time.Duration

	// active is true while the wal-g scrapes run. Metrics derived from storage are exported only then.
	active         atomic.Bool
	exporterActive prometheus.Gauge

	// Metrics
	pitrWindow   prometheus.Gauge
	errors       *prometheus.CounterVec
	scrapeErrors prometheus.Counter

	// Metrics of backups
	backupCount            *prometheus.GaugeVec
	orphanedBackups        prometheus.Gauge
	backupInfo             *prometheus.GaugeVec
	backupStartTimestamp   *prometheus.GaugeVec
	backupFinishTimestamp  *prometheus.GaugeVec
	backupUncompressedSize *prometheus.GaugeVec
	backupCompressedSize   *prometheus.GaugeVec
	backupScrapeDuration   prometheus.Gauge

	// Metrics of wal-verify
	walVerifyCheck       *prometheus.GaugeVec
	walIntegrity         *prometheus.GaugeVec
	verifyScrapeDuration prometheus.Gauge

	// Storage aliveness metrics
	storageAlive   prometheus.Gauge
	storageLatency prometheus.Gauge
}

// BackupInfo represents backup information from backup-list --detail --json
// Updated to match real wal-g output format
type BackupInfo struct {
	BackupName       string      `json:"backup_name"`
	Time             time.Time   `json:"time"`
	WalFileName      string      `json:"wal_file_name"`
	StorageName      string      `json:"storage_name"`
	StartTime        time.Time   `json:"start_time"`
	FinishTime       time.Time   `json:"finish_time"`
	DateFmt          string      `json:"date_fmt"`
	Hostname         string      `json:"hostname"`
	DataDir          string      `json:"data_dir"`
	PgVersion        int         `json:"pg_version"`
	StartLSN         uint64      `json:"start_lsn"`  // Real wal-g returns this as number
	FinishLSN        uint64      `json:"finish_lsn"` // Real wal-g returns this as number
	IsPermanent      bool        `json:"is_permanent"`
	SystemIdentifier uint64      `json:"system_identifier"`
	UncompressedSize int64       `json:"uncompressed_size"`
	CompressedSize   int64       `json:"compressed_size"`
	UserData         interface{} `json:"user_data,omitempty"`
	// Note: Real WAL-G doesn't include is_full field, we determine it from backup name
}

// WalVerifyResponse represents information from wal-verify integrity timeline --json
type WalVerifyResponse struct {
	Integrity IntegrityData `json:"integrity"`
	Timeline  TimelineData  `json:"timeline"`
}

// IntegrityData represents the inner integrity object
type IntegrityData struct {
	Status  string            `json:"status"`
	Details []IntegrityDetail `json:"details"`
}

// IntegrityDetail represents the individual items in the integrity details array
type IntegrityDetail struct {
	TimelineID    int    `json:"timeline_id"`
	StartSegment  string `json:"start_segment"`
	EndSegment    string `json:"end_segment"`
	SegmentsCount int    `json:"segments_count"`
	Status        string `json:"status"`
}

// TimelineData represents the inner timeline object
type TimelineData struct {
	Status  string         `json:"status"`
	Details TimelineDetail `json:"details"`
}

// TimelineDetail represents the timeline details object
type TimelineDetail struct {
	CurrentTimelineID        int `json:"current_timeline_id"`
	HighestStorageTimelineID int `json:"highest_storage_timeline_id"`
}

// Helper method to get backup type
func (b *BackupInfo) GetBackupType() string {
	// WAL-G doesn't include is_full in JSON output, so we determine backup type
	// from the backup name using the actual WAL-G naming convention:
	// - Incremental backups have "_D_" in their name (added during delta backup creation)
	// - Full backups don't have "_D_" in their name
	if b.IsFullBackup() {
		return "full"
	}
	return "delta"
}

// Helper method to check if backup is full
func (b *BackupInfo) IsFullBackup() bool {
	// In WAL-G, incremental/delta backups get "_D_" suffix added to their name
	// (see backup_push_handler.go line 285: bh.CurBackupInfo.Name = bh.CurBackupInfo.Name + "_D_" + ...)
	// So if backup name contains "_D_", it's incremental; otherwise it's full
	return !strings.Contains(b.BackupName, "_D_")
}

// parentIndices finds the parent of each delta backup in the same storage (-1 if it is not found or not unique)
func parentIndices(backups []BackupInfo) []int {
	parents := make([]int, len(backups))
	for i := range backups {
		parents[i] = -1
		_, parentWalFile, isDelta := strings.Cut(backups[i].BackupName, "_D_")
		if !isDelta {
			continue
		}

		for j := range backups {
			candidate := &backups[j]
			if j == i || candidate.StorageName != backups[i].StorageName || candidate.WalFileName != parentWalFile ||
				candidate.FinishLSN > backups[i].StartLSN {
				continue
			}
			if parents[i] != -1 {
				parents[i] = -1 // Several backups match, the parent cannot be determined
				break
			}
			parents[i] = j
		}
	}

	return parents
}

// isRestorable checks that the chain of parents of a backup reaches a full backup
func isRestorable(backups []BackupInfo, parents []int, i int) bool {
	for parents[i] >= 0 {
		i = parents[i]
	}
	return backups[i].IsFullBackup()
}

// ScrapeConfig sets how often a wal-g command runs and how long one run may take.
type ScrapeConfig struct {
	Interval time.Duration
	Timeout  time.Duration
}

// effectiveTimeout bounds a single run so it cannot overrun the scrape interval.
func (c ScrapeConfig) effectiveTimeout() time.Duration {
	return min(c.Timeout, c.Interval)
}

// newBackupGauge creates a gauge with one series per backup.
func newBackupGauge(name, help string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, []string{"backup_name"})
}

// NewWalgExporter creates a new WAL-G exporter
func NewWalgExporter(
	logger *slog.Logger,
	walgPath string,
	backupScrape ScrapeConfig,
	verifyScrape ScrapeConfig,
	storageScrape ScrapeConfig,
	walgConfigPath string,
	roleChecker RoleChecker,
	roleCheckInterval time.Duration,
) *WalgExporter {
	return &WalgExporter{
		logger:            logger,
		walgPath:          walgPath,
		backupScrape:      backupScrape,
		verifyScrape:      verifyScrape,
		storageScrape:     storageScrape,
		walgConfigPath:    walgConfigPath,
		roleChecker:       roleChecker,
		roleCheckInterval: roleCheckInterval,

		exporterActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_exporter_active",
			Help: "Whether this exporter runs wal-g scrapes (1) or is idle because PostgreSQL is not primary (0)",
		}),

		pitrWindow: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_pitr_window_seconds",
			Help: "Point-in-time recovery window size in seconds",
		}),

		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "walg_errors_total",
			Help: "Total number of WAL-G errors",
		}, []string{"operation", "error_type"}),

		walVerifyCheck: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "walg_wal_verify_status",
			Help: "WAL verify status (1 = OK, 0 = FAILURE, 2 = WARNING, -1 = UNKNOWN)",
		}, []string{"operation"}),

		walIntegrity: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "walg_wal_integrity_status",
			Help: "WAL integrity status (1 = FOUND, 0 = MISSING)",
		}, []string{"timeline_id", "timeline_hex"}),

		backupCount: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "walg_backups",
			Help: "Number of backups by type",
		}, []string{"backup_type"}),

		orphanedBackups: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_orphaned_backups",
			Help: "Number of delta backups whose chain of parents does not reach a full backup",
		}),

		backupInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "walg_backup_info",
			Help: "Information about stored backups. Value is always 1.",
		}, []string{"backup_name", "backup_type", "wal_file", "pg_version", "start_lsn", "finish_lsn", "is_permanent",
			"delta_origin", "hostname"}),

		backupStartTimestamp:   newBackupGauge("walg_backup_start_timestamp", "Start time of the backup (Unix timestamp)."),
		backupFinishTimestamp:  newBackupGauge("walg_backup_finish_timestamp", "Finish time of the backup (Unix timestamp)."),
		backupUncompressedSize: newBackupGauge("walg_backup_uncompressed_size_bytes", "Uncompressed size of the backup in bytes."),
		backupCompressedSize:   newBackupGauge("walg_backup_compressed_size_bytes", "Compressed size of the backup in bytes."),

		backupScrapeDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_backup_list_duration_seconds",
			Help: "Time taken to execute 'backup-list' during the last collector run.",
		}),

		verifyScrapeDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_wal_verify_duration_seconds",
			Help: "Time taken to execute 'wal-verify' during the last collector run.",
		}),

		scrapeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "walg_scrape_errors_total",
			Help: "Total number of scrape errors",
		}),

		storageAlive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_storage_up",
			Help: "Storage connectivity status (1 = up, 0 = down)",
		}),

		storageLatency: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "walg_storage_latency_seconds",
			Help: "Storage operation latency in seconds",
		}),
	}
}

// Describe implements the Prometheus Collector interface
func (e *WalgExporter) Describe(ch chan<- *prometheus.Desc) {
	e.exporterActive.Describe(ch)
	e.pitrWindow.Describe(ch)
	e.errors.Describe(ch)
	e.walVerifyCheck.Describe(ch)
	e.walIntegrity.Describe(ch)
	e.backupCount.Describe(ch)
	e.orphanedBackups.Describe(ch)
	e.backupInfo.Describe(ch)
	e.backupStartTimestamp.Describe(ch)
	e.backupFinishTimestamp.Describe(ch)
	e.backupUncompressedSize.Describe(ch)
	e.backupCompressedSize.Describe(ch)
	e.backupScrapeDuration.Describe(ch)
	e.verifyScrapeDuration.Describe(ch)
	e.scrapeErrors.Describe(ch)
	e.storageAlive.Describe(ch)
	e.storageLatency.Describe(ch)
}

// Collect implements the Prometheus Collector interface.
// While idle, only the exporter state and the error counters are exported: storage-derived gauges such as
// walg_storage_up would read 0 and trigger alerts on replicas.
func (e *WalgExporter) Collect(ch chan<- prometheus.Metric) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	e.exporterActive.Collect(ch)
	e.errors.Collect(ch)
	e.scrapeErrors.Collect(ch)
	if !e.active.Load() {
		return
	}

	e.pitrWindow.Collect(ch)
	e.walVerifyCheck.Collect(ch)
	e.walIntegrity.Collect(ch)
	e.backupCount.Collect(ch)
	e.orphanedBackups.Collect(ch)
	e.backupInfo.Collect(ch)
	e.backupStartTimestamp.Collect(ch)
	e.backupFinishTimestamp.Collect(ch)
	e.backupUncompressedSize.Collect(ch)
	e.backupCompressedSize.Collect(ch)
	e.backupScrapeDuration.Collect(ch)
	e.verifyScrapeDuration.Collect(ch)
	e.storageAlive.Collect(ch)
	e.storageLatency.Collect(ch)
}

// Start begins the metrics collection loop. In primary-only mode the wal-g scrapes run only while
// PostgreSQL is primary; otherwise they always run.
func (e *WalgExporter) Start(ctx context.Context) {
	if e.roleChecker == nil {
		e.runActive(ctx)
		return
	}

	gate := &roleGate{
		logger:   e.logger,
		checker:  e.roleChecker,
		interval: e.roleCheckInterval,
		run:      e.runActive,
		onError: func(err error) {
			e.errors.WithLabelValues("role-check", roleCheckErrorType(err)).Inc()
		},
	}
	gate.Run(ctx)
}

// runActive exports the scraped metrics while the scrapes run. It returns after ctx is done and the scrapes
// have stopped, then clears the scraped metrics so that a later activation does not show stale values.
func (e *WalgExporter) runActive(ctx context.Context) {
	e.setActive(true)
	e.runScrapers(ctx)
	e.setActive(false)
	e.resetScrapedMetrics()
}

func (e *WalgExporter) setActive(active bool) {
	e.active.Store(active)
	if active {
		e.exporterActive.Set(1)
	} else {
		e.exporterActive.Set(0)
	}
}

// resetScrapedMetrics clears the metrics derived from storage. Counters are kept.
func (e *WalgExporter) resetScrapedMetrics() {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.pitrWindow.Set(0)
	e.walVerifyCheck.Reset()
	e.walIntegrity.Reset()
	e.backupCount.Reset()
	e.orphanedBackups.Set(0)
	e.backupInfo.Reset()
	e.backupStartTimestamp.Reset()
	e.backupFinishTimestamp.Reset()
	e.backupUncompressedSize.Reset()
	e.backupCompressedSize.Reset()
	e.backupScrapeDuration.Set(0)
	e.verifyScrapeDuration.Set(0)
	e.storageAlive.Set(0)
	e.storageLatency.Set(0)
}

// runScrapers runs the wal-g scrapes until ctx is done.
func (e *WalgExporter) runScrapers(ctx context.Context) {
	tickerStorage := time.NewTicker(e.storageScrape.Interval)
	defer tickerStorage.Stop()
	tickerBackup := time.NewTicker(e.backupScrape.Interval)
	defer tickerBackup.Stop()
	tickerWalVerify := time.NewTicker(e.verifyScrape.Interval)
	defer tickerWalVerify.Stop()

	// The checks run one at a time in this goroutine on purpose: running several
	// wal-g processes at once multiplies memory use. Every command therefore has
	// a timeout, so that one hung call cannot stop the others.

	// Initial scrape
	for _, scrape := range []func(context.Context){e.checkStorageAliveness, e.scrapeBackupMetrics, e.scrapeWalMetrics} {
		if ctx.Err() != nil {
			e.logger.Info("Exporter context canceled, stopping metrics collection")
			return
		}
		scrape(ctx)
	}

	e.logger.Info("Initial WAL-G metrics scrape completed; starting periodic collection")
	for {
		select {
		case <-ctx.Done():
			e.logger.Info("Exporter context canceled, stopping metrics collection")
			return
		case <-tickerStorage.C:
			e.checkStorageAliveness(ctx)
		case <-tickerBackup.C:
			e.scrapeBackupMetrics(ctx)
		case <-tickerWalVerify.C:
			e.scrapeWalMetrics(ctx)
		}
	}
}

// scrapeBackupMetrics collects backup metrics from WAL-G
func (e *WalgExporter) scrapeBackupMetrics(ctx context.Context) {
	start := time.Now()
	defer func() {
		e.backupScrapeDuration.Set(time.Since(start).Seconds())
	}()

	// Get backup information
	backups, err := e.getBackupInfo(ctx)
	if ctx.Err() != nil {
		return // stopped (shutdown or idle); not a wal-g failure
	}
	if err != nil {
		e.logger.Error("Error getting backup info", "error", err, "operation", "backup-list")
		e.scrapeErrors.Inc()
		e.errors.WithLabelValues("backup-list", "command_failed").Inc()
		return
	}

	// Find the parent of each delta backup
	parents := parentIndices(backups)

	// Update backup metrics
	e.updateBackupMetrics(backups, parents)

	// Calculate PITR window
	e.updatePitrWindow(backups, parents)

	e.logger.Info("Metrics for backups scrape completed", "duration", time.Since(start))
}

// scrapeWalMetrics collects wal metrics from WAL-G
func (e *WalgExporter) scrapeWalMetrics(ctx context.Context) {
	start := time.Now()
	defer func() {
		e.verifyScrapeDuration.Set(time.Since(start).Seconds())
	}()

	// Get WAL verify information
	verifyData, err := e.getWalVerify(ctx)
	if ctx.Err() != nil {
		return // stopped (shutdown or idle); not a wal-g failure
	}
	if err != nil {
		e.logger.Error("Error getting WAL verify info", "error", err, "operation", "wal-verify")
		e.scrapeErrors.Inc()
		e.errors.WithLabelValues("wal-verify", "command_failed").Inc()
		return
	}

	// Update WAL verify metrics
	e.updateWalMetrics(verifyData)

	e.logger.Info("Metrics for WALs verify scrape completed", "duration", time.Since(start))
}

// runWalg runs one wal-g command and returns its stdout. The command is killed
// after timeout, so a hung wal-g call cannot stall the sequential loop in runScrapers.
// It is also killed when ctx is done; that is reported as ctx's error, not as a timeout.
func (e *WalgExporter) runWalg(ctx context.Context, timeout time.Duration, args ...string) ([]byte, error) {
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if e.walgConfigPath != "" {
		args = append(args, "--config", e.walgConfigPath)
	}
	cmd := exec.CommandContext(runCtx, e.walgPath, args...)
	cmd.WaitDelay = walgWaitDelay
	output, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return nil, fmt.Errorf("timed out after %s: %w", timeout, runCtx.Err())
	}
	return output, err
}

// getBackupInfo executes wal-g backup-list --detail --json
func (e *WalgExporter) getBackupInfo(ctx context.Context) ([]BackupInfo, error) {
	output, err := e.runWalg(ctx, e.backupScrape.effectiveTimeout(), "backup-list", "--detail", "--json")
	if err != nil {
		return nil, fmt.Errorf("failed to execute backup-list: %w", err)
	}

	var backups []BackupInfo
	if err := json.Unmarshal(output, &backups); err != nil {
		return nil, fmt.Errorf("failed to parse backup-list output: %w", err)
	}

	return backups, nil
}

// getWalVerify executes wal-g wal-verify integrity timeline --json
func (e *WalgExporter) getWalVerify(ctx context.Context) (*WalVerifyResponse, error) {
	output, err := e.runWalg(ctx, e.verifyScrape.effectiveTimeout(), "wal-verify", "integrity", "timeline", "--json")
	if err != nil {
		return nil, fmt.Errorf("failed to execute wal-verify: %w", err)
	}

	var walVerifyResponse WalVerifyResponse
	if err := json.Unmarshal(output, &walVerifyResponse); err != nil {
		return nil, fmt.Errorf("failed to parse wal-verify output: %w", err)
	}

	return &walVerifyResponse, nil
}

// updateBackupMetrics updates backup-related metrics with detailed labels
func (e *WalgExporter) updateBackupMetrics(backups []BackupInfo, parents []int) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Reset metrics
	e.backupCount.Reset()
	e.backupInfo.Reset()
	e.backupStartTimestamp.Reset()
	e.backupFinishTimestamp.Reset()
	e.backupUncompressedSize.Reset()
	e.backupCompressedSize.Reset()

	fullCount, deltaCount, orphanedCount := 0, 0, 0

	// Create detailed metrics for each backup
	for i := range backups {
		backup := &backups[i]
		backupType := backup.GetBackupType()
		if backup.IsFullBackup() {
			fullCount++
		} else {
			deltaCount++
		}
		if !isRestorable(backups, parents, i) {
			orphanedCount++
		}

		isPermanent := strconv.FormatBool(backup.IsPermanent)

		// Get parent backup name for delta backups (empty for full backups and when the parent cannot be determined)
		deltaOriginBackupName := ""
		if parents[i] >= 0 {
			deltaOriginBackupName = backups[parents[i]].BackupName
		}

		// Labels for detailed backup information
		labels := []string{
			backup.BackupName,              // backup_name
			backupType,                     // backup_type
			backup.WalFileName,             // wal_file
			strconv.Itoa(backup.PgVersion), // pg_version
			LSN(backup.StartLSN).String(),  // start_lsn
			LSN(backup.FinishLSN).String(), // finish_lsn
			isPermanent,                    // is_permanent
			deltaOriginBackupName,          // delta_origin
			backup.Hostname,                // hostname
		}
		e.backupInfo.WithLabelValues(labels...).Set(1)

		// Set start and finish timestamps for this specific backup
		e.backupStartTimestamp.WithLabelValues(backup.BackupName).Set(float64(backup.StartTime.Unix()))
		e.backupFinishTimestamp.WithLabelValues(backup.BackupName).Set(float64(backup.FinishTime.Unix()))

		// Set the size metrics for the specific backup
		e.backupUncompressedSize.WithLabelValues(backup.BackupName).Set(float64(backup.UncompressedSize))
		e.backupCompressedSize.WithLabelValues(backup.BackupName).Set(float64(backup.CompressedSize))
	}

	// Set backup counts by type
	e.backupCount.WithLabelValues("full").Set(float64(fullCount))
	e.backupCount.WithLabelValues("delta").Set(float64(deltaCount))
	e.orphanedBackups.Set(float64(orphanedCount))
}

func mapStatus(status string) float64 {
	switch status {
	case "OK":
		return 1.0
	case "WARNING":
		return 2.0
	case "FAILURE":
		return 0.0
	default:
		return -1.0 // "UNKNOWN" state
	}
}

// updateWalMetrics updates WAL-related metrics
func (e *WalgExporter) updateWalMetrics(verifyData *WalVerifyResponse) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Reset metrics
	e.walVerifyCheck.Reset()
	e.walIntegrity.Reset()

	e.walVerifyCheck.WithLabelValues("integrity").Set(mapStatus(verifyData.Integrity.Status))
	e.walVerifyCheck.WithLabelValues("timeline").Set(mapStatus(verifyData.Timeline.Status))

	timelineStatusMap := make(map[int]bool)
	for _, data := range verifyData.Integrity.Details {
		id := data.TimelineID
		// If a single segment is not "FOUND", the entire timeline is marked failed (false)
		if data.Status != "FOUND" {
			timelineStatusMap[id] = false
			continue
		}
		// Initialize the timeline as true if we haven't seen it yet
		if _, exists := timelineStatusMap[id]; !exists {
			timelineStatusMap[id] = true
		}
	}

	for id, isTimelineOK := range timelineStatusMap {
		timelineStr := strconv.Itoa(id)
		// Also show the timeline in hex, in the uppercase form used by WAL file names
		timelineHex := fmt.Sprintf("%08X", id)

		statusTimeline := 0.0
		if isTimelineOK {
			statusTimeline = 1.0
		}

		e.walIntegrity.WithLabelValues(timelineStr, timelineHex).Set(statusTimeline)
	}
}

// updatePitrWindow calculates and updates the PITR window size
func (e *WalgExporter) updatePitrWindow(backups []BackupInfo, parents []int) {
	if len(backups) == 0 {
		e.pitrWindow.Set(0)
		return
	}

	// Find earliest non-permanent backup that can be restored
	var earliestEligibleBackup *BackupInfo

	for i := range backups {
		// Skip permanent backups and backups whose chain of parents does not reach a full backup
		if backups[i].IsPermanent || !isRestorable(backups, parents, i) {
			continue
		}

		// Update if this is the first eligible backup or older than the current find
		if earliestEligibleBackup == nil || pitrStart(&backups[i]).Before(pitrStart(earliestEligibleBackup)) {
			earliestEligibleBackup = &backups[i]
		}
	}

	// If no backups or no eligible backups found, set window to 0
	if earliestEligibleBackup == nil {
		e.pitrWindow.Set(0)
		return
	}

	// Calculate window, ensuring we don't report negative time
	window := time.Since(pitrStart(earliestEligibleBackup)).Seconds()
	if window < 0 {
		window = 0
	}

	e.pitrWindow.Set(window)
}

func pitrStart(backup *BackupInfo) time.Time {
	if backup.FinishTime.IsZero() {
		return backup.Time
	}
	return backup.FinishTime
}

// checkStorageAliveness checks if the storage backend is accessible
func (e *WalgExporter) checkStorageAliveness(ctx context.Context) {
	start := time.Now()

	// Try a simple WAL-G command to test storage connectivity
	_, err := e.runWalg(ctx, e.storageScrape.effectiveTimeout(), "st", "check", "read")
	if ctx.Err() != nil {
		return // stopped (shutdown or idle); not a storage failure. A timeout still counts as one.
	}
	latency := time.Since(start).Seconds()

	// Set latency regardless of success/failure
	e.storageLatency.Set(latency)

	if err != nil {
		e.logger.Error("Storage aliveness check failed", "error", err, "duration", latency)
		e.storageAlive.Set(0)
		e.errors.WithLabelValues("storage-check", "connectivity_failed").Inc()
	} else {
		e.storageAlive.Set(1)
		e.logger.Info("Storage check completed", "duration", latency)
	}
}
