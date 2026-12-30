# Working on WAL-G

Keep changes narrow and preserve backup/restore compatibility. These notes are
review aids, not a substitute for reading the code on the branch being changed.

Byzantine failures are outside the project's failure model. Do not add checks
solely to defend against them.

## Keep these notes useful

- When a task reveals a non-obvious, reusable invariant or failure mode, add or
  revise a short note here with a code pointer or regression test. Prefer a test
  for behavior that can be tested. Include the documentation change in review.
- Recheck relevant notes against the current branch; correct or remove obsolete
  claims instead of accumulating contradictory advice. Distinguish implemented
  behavior, a reproduced bug, and a proposed design.
- Do not record session transcripts, temporary paths, credentials, incident
  details, or transient CI status. Put substantial design discussions in docs
  or an issue/PR and link them. Documentation does not authorize unrelated
  changes, publishing, merging, or deleting data.

## Where to look

- `cmd/<database>` and `main/<database>`: command wiring and binaries.
- `internal/databases/<database>`: database-specific backup, restore and WAL
  handling. PostgreSQL code is also used by Greenplum segment operations.
- `pkg/storages/storage`, backend packages and `internal/multistorage`: storage
  contracts, implementations, destination selection and operation policies.
- `internal/daemon`, PostgreSQL's `daemon_handler.go`, and `internal/asm`:
  daemon protocol, command execution and archive-status bookkeeping.
- `Makefile`, `.github/workflows`, `docker` and `tests_func`: build/test setup.
  Read the current Go version, build tags and experiment settings there; do not
  copy a toolchain recipe from an old release. `cmd/pg/exporter` and `cmd/mysql/exporter` have their own modules.

## PostgreSQL backup identity and publication

- A backup exists for listing/restoration when its stop sentinel exists; a
  directory or tar object alone is not a completed backup. See
  `internal/backup.go` (`SentinelExists`, `CheckExistence`, `UploadSentinel`).
- Absence of a sentinel does not prove that a writer has stopped. Files may be
  an in-progress attempt or abandoned garbage. Cleanup and reservation ownership
  need separate reasoning from backup visibility.
- Backup names are not unique attempt IDs. Replicas sharing a restartpoint can
  produce the same name. Review both local and streaming paths in
  `backup_push_handler.go`, `query_runner.go` and `streaming_base_backup.go`.
- Reusing an incomplete backup's name can mix old and new objects. Restore lists
  `tar_partitions` (`backup.go:GetTarNames`, `tars_to_extract_provider.go`);
  metadata filtering is not unconditional, and backups without file metadata
  are supported. Do not assume a new sentinel makes stale tar files harmless.
- Empty directories are not payload. SeaweedFS 4.40 can return a CommonPrefix
  after its last object has been deleted. If checking for leftover data, inspect
  actual objects within the exact backup prefix, including zero-byte objects;
  fail on inspection errors rather than treating them as an empty listing.
- Recovery deletion can infer WAL segment size for legacy sentinels from the
  backup name and start LSN only when both WAL names are missing.
  Keep WALs on ambiguous or conflicting evidence.
  See `TestRecoveryPostgresWALSegmentSize` and `TestRecoveryGreenplumLegacyPermanentBackup`.
- Policy deletion needs a non-permanent backup for forward WAL retention.
  Treat deferred WAL cleanup as a preflight failure: `DeletionPlan.Execute`
  can otherwise report it after deletion. See `TestDeletePolicyPostgresRefusesUnsafeCatalog`.
- Policy deletion can resolve ambiguous WAL sizes only within a single cluster
  and timeline: every backup must agree and one must uniquely confirm the size.
  See `policyWALSegmentSize` and `TestDeletePolicyWALSizeEvidence`.
- After sentinel removal, a retry cannot distinguish leftover payload from an
  active upload. Stop on non-empty unpublished backup prefixes. See
  `checkUnpublishedBackups` and `TestDeletePolicyInterruptedRemoval`.

### Reservation/deletion design under discussion

[Backup-name reservation (#2707)](https://github.com/wal-g/wal-g/pull/2707)
is separate from sentinel-based publication. Check which parts your branch
actually implements. A HEAD/Exists followed by PUT is not an exclusive claim.

The proposed deletion ordering is: remove the sentinel and confirm success,
remove the payload and confirm success, then release the reservation. This is
not guaranteed by the current shared `internal/delete_handler.go`, which passes
selected objects together to `DeleteObjects`. Sorting one batch is not a
transaction or a barrier between these phases. Safe release also requires
excluding stale writers and overlapping cleanup; a missing sentinel or an old
timestamp alone cannot establish that. Reservation release remains a separate
protocol change, not a consequence of ignoring empty directories.
Removing a sentinel also does not protect a restore that has already read it.

## Greenplum and Cloudberry incremental backups

- The Greenplum AO delta setting must apply before the PostgreSQL bundle skips files by mtime.
  With AO deltas disabled, a file below the shared-storage threshold can reuse its parent tar copy by mtime.
  A shared AO object moving into tar needs a full copy even when its mtime matches.
  Greenplum 6 and Cloudberry heap pages use layout version 14.
  The shared PostgreSQL page-header check accepts that layout for LSN scans and checksum verification.
  See `docker/gp_tests/scripts/tests/heap_only_delta_test.sh` for the segment manifests and restore checks.

## Storage and failure semantics

- Preserve the selected destination and its prefix through wrappers. A guarantee
  on one storage is not a distributed guarantee across failover destinations.
  Inspect `internal/multistorage/folder.go`, its policies and stats collector;
  do not infer mid-operation failover from the configuration's name.
- Cancellation or a lost response does not imply that an object was not written.
  Test ambiguous success and retries; avoid silently releasing ownership or
  retrying on another destination after an exclusivity conflict.
- Keep per-storage endpoint discovery, credentials and HTTP transport changes
  isolated. Changing a shared transport can affect an already active primary
  client. Check `pkg/storages/s3/session.go` and its tests.
- `UploadDto` and `RegularUploader.UploadJSON` request the metadata storage
  class. Use `WithMetadataStorageClass` for direct metadata uploads, such as
  PostgreSQL's extended metadata and size journals. The selected S3 destination
  resolves its own metadata class and falls back to its regular class.
- Recursive filesystem listings can contain leading slashes. Normalize paths
  before applying protected-prefix filters, and test both forms through wrappers.

## Avoid listings in hot paths

- Design around direct object access rather than directory enumeration (`ls`,
  `ReadDir`) or S3 LIST. Directories and prefixes can contain thousands or
  millions of entries. Local `pg_wal` enumeration has been observed to become
  the main archival bottleneck; local filesystem access is not automatically
  cheap. Review scan frequency in `bguploader.go` as well as storage LIST calls.
- Prefer deriving the next WAL filename or numbered tar name from the format,
  or using recorded metadata, instead of listing to discover predictable names.
  Respect timeline/segment-size rules and the actual tar naming scheme; a
  missing predicted object must not silently hide gaps or late arrivals.
- For every necessary listing, state the approximate expected entry count,
  prefix/directory scope and frequency. Bound traversal and memory use, stop
  early when possible, and avoid rescanning per WAL or per object. Pagination
  alone does not make a full scan of millions of keys inexpensive.
- `wal-verify` lists the WAL folder once with `storage.WalkObjects` into a
  per-timeline sorted segment index (`wal_folder_index.go`, about 8 B/segment).
  The scanner keeps status/timeline runs, not one entry per segment. Do not
  reintroduce retained object slices, filename lists, hash sets or per-segment
  scan records. Compare against the reference scan in
  `TestWalVerifyIntegrityMatchesReference` and watch
  `BenchmarkWalVerifyLargeWalFolder` B/op.
- Listings can still be appropriate, for example to verify that deletion left
  no unexpected objects. Keep such checks scoped to the affected backup prefix,
  outside the steady-state hot path where possible, and account for their cost.
- Access probes must not use `ListFolder`: on S3 it paginates the whole prefix
  (or all versions). Use `storage.CheckReadAccess`; S3 sends one ListObjectsV2
  with `MaxKeys=1` and no delimiter. Wrappers such as `LimitedFolder` must
  forward it. See `pkg/storages/s3/read_check_test.go`. The multistorage alive
  checker's `readCheck` still uses `ListFolder`.
- PostgreSQL/Greenplum copy plans must not enumerate storage roots or shared
  AO/PAX namespaces to select one backup. Resolve shared keys from manifests,
  and stat only planned destination keys before publishing anything. See
  `internal/copy/selected_inventory_test.go`. WAL-directory discovery still
  preserves the existing timeline/history contract.

## WAL pipelines

- The daemon can reuse parsed public keys across WAL uploads. Read the
  configured OpenPGP key file for each upload so replacement is observed, and
  propagate read or parse errors. Each object still gets a new encryption
  writer. See `internal/crypto/openpgp/upload_key_cache_test.go`.

- Keep one `pgproto3.Backend` per `wal-send` connection, including startup and
  COPY: it can buffer the next query while reading CopyDone. Hand reading back
  to the command loop only after the COPY reader exits, and serialize each
  `Send`/`Flush` batch with `writeMu`. Preserve `SetMaxBodyLen` when constructing
  the backend. See `wal_send_protocol_test.go`.
- Validate `wal-send` with stock PostgreSQL clients as well as `pglogrepl`.
  `pg_receivewal` requests `SHOW data_directory_mode` and `SHOW wal_segment_size`,
  and physical `IDENTIFY_SYSTEM` needs a SQL NULL `dbname`, not an empty string.
  See `wal_send_handler.go:handleQuery`, `handleIdentifySystem` and the opt-in
  stock-client/standby tests in `wal_send_postgres_test.go`.
- Physical `XLogData` has no timeline field. A timeline transition requires
  ending COPY and reporting the successor timeline and switch LSN; changing the
  storage filename cannot notify the receiver. Validate history and the fork
  position before selecting a successor (`wal_send_handler.go:run`).
- Live timeline discovery cannot require an old-timeline `.partial`: promotion
  at a segment boundary creates none. While waiting for missing WAL, refresh
  archive identity through the shared cache every 12 polling intervals; keep
  this slower than individual WAL polls. See `wal_send_regression_test.go`
  (`TestWalSendLiveTimelineSwitchWithoutPartial`,
  `TestWalSendIdleTimelineDiscoverySharesRefresh`).
- A WAL-sized decoded payload can still end with a checksum/read error. Drain
  the decoder to EOF before releasing the final streaming chunk. Serialize late
  prefetch publication with foreground cleanup so consumed files cannot reappear;
  see `wal_send_regression_test.go`.
- `pg_walfile_name()` maps an exact segment boundary to the preceding file.
  Archive fixtures that exclude the active WAL must use the insertion LSN + 1
  and omit future/preallocated files, or they may drop the just-switched segment.
  Perform that addition in Go: PostgreSQL 10 lacks SQL `pg_lsn + integer`.
  See `wal_send_cli_test.go` and `wal_send_postgres_test.go`.
- Promotion may finish before its checkpoint recycles old WAL. In standby test
  fixtures, finish that checkpoint before generating the new WAL to archive;
  otherwise `pg_wal` entries can disappear between `ReadDir` and `ReadFile`.
  See `wal_send_postgres_test.go:TestWalSendRealPostgresStandby`.
- Distinguish foreground WAL completion, background work, metadata flushes and
  acknowledgment to PostgreSQL. Trace standalone and daemon paths separately;
  a client timeout is not evidence that all server-side work was cancelled.
- `WALG_UPLOAD_CONCURRENCY` and `TOTAL_BG_UPLOADED_LIMIT` are different controls.
  The latter is not a worker count. Its precise cycle/lookahead semantics vary
  between pipeline revisions; verify `wal_push_handler.go`, `bguploader.go` and
  the daemon implementation on the target branch. Raising it does not by itself
  prove autonomous backlog draining.
- For idle-backlog bugs, test a blocked foreground upload, a blocked background
  upload, more ready WALs than the discovery window, and no further client calls.
  CPU waves alone do not identify a scheduler bug or a storage bottleneck.
- Daemon reconciliation reads directory order, not WAL order. Retain and merge
  both bounded candidate batches. Before a far-ahead listed WAL, refill nearer
  sequential candidates; follow the listed run only after prediction is exhausted.
  Order eligible retries and pending candidates by filename without blocking
  other workers on an earlier upload. Refill the next prediction batch before
  draining newer retries, even when ASM hits consumed the current batch. See
  `TestDaemonArchiverRetryPriorityAcrossBatches` in `daemon_archiver_progress_test.go`,
  alongside its sequential-priority and blocked-upload regression tests.
- When directory reconciliation is due, stop extending the current bounded
  batch so retained far-ahead WALs cannot postpone it indefinitely. Preserve
  the sequential cursor while draining that batch, and track progress for an
  open directory pass too. See `TestDaemonArchiverReconcilesRetainedBatch`.
- Publish prefetched files only after successful download/decompression and
  finalization. On upload errors, close source files and compression pipe readers
  so producers cannot remain blocked. See `prefetch.go`, `uploader.go`,
  `compress_and_encrypt.go` and their failure-path tests.
- MongoDB binary-backup paths remain protected only while the original
  `$backupCursor` is alive. Treat a cursor error or zero cursor ID as fatal,
  cancel file packing, and recheck the cursor after the last file is copied;
  a `mongod` restart cannot continue from the cached file list. See
  `internal/databases/mongo/binary/backup_cursor.go` and `backup.go`.

## Validation and handoff

- For external Greenplum backups, a finished backup label belongs to one
  stanza. The recovery boundary is the common distributed restore point
  recorded after every component backup. The regression test is
  `docker/gp_tests/scripts/tests/pgbackrest_full_restore.sh`.

- MongoDB binary and Redis AOF/TS backups share `WALG_BACKUP_FILE_PART_SIZE` and
  `internal/fileparts`.
  A regular composer can leave partially filled tarballs queued; close them before
  placing a file part in its own archive. Restore lists each payload's
  `tar_partitions` once (regular
  archives plus roughly `sum(ceil(file_size / part_size))` split archives) and
  validates completeness against its own sentinel, including attached TS data.
  Keep Redis metadata mutable through deferred publication: `aof_ts` retrieves
  the main sentinel again after upload. See Redis `file_parts_test.go` and
  `archive/backup_test.go:TestRedisMetaConstructorPreservesFinalizedSentinel`.

- Start with a failing reproducer; run focused tests, affected package suites and
  race tests for concurrency changes. Use the current Makefile/CI recipes for
  native dependencies and integration tests. Include Greenplum where shared
  PostgreSQL behavior changes.
- Tests that drive `refill()` manually use `archiveTestManualArchiver` in
  `daemon_archiver_test.go`. An empty client anchor does not stop the scanner
  from pruning retries after a notification.
- PostgreSQL package test initializers export Viper defaults to the environment.
  CLI integration tests must isolate inherited configuration variables; otherwise
  defaults such as `WALG_PG_WAL_SIZE=16` override an explicit 64 MiB config file.
  See `wal_send_cli_test.go:walSendCLIStandby`.
- A compiled Go test binary still runs all package initializers with `-test.run`.
  PostgreSQL's pagefile fixtures load `../../../test/testdata` before any test;
  ship those files with the binary and preserve its package-relative working
  directory. `docker/pg_tests/Dockerfile_prefix` checks that runtime layout with
  `postgres.test -test.run='^$'` during the image build.
- Check Windows behavior rather than assuming Unix error identities. Cross-
  compilation does not execute Windows tests.
- Sleeping past a timer deadline does not prove its goroutine handled the event.
  For in-process timer tests, use `testing/synctest` and wait for goroutines to
  block before changing fixture state; see `replay_applier_test.go` in Mongo stages.
- Report what actually ran: mocked SDK calls, a real storage service, a real
  PostgreSQL restore and the Docker matrix are different levels of evidence.
  Local green tests do not mean CI is green or a production rollout is proven.
- For backports, inspect the deployed base and dependencies. Do not import a
  newer SDK or unrelated defaults to resolve a cherry-pick conflict. Preserve
  authorship and keep independent fixes independently reviewable.
