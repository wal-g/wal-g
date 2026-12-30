# WAL-G for PostgreSQL

You can use wal-g as a tool for making encrypted, compressed PostgreSQL backups (full and incremental) and push/fetch them to/from remote storages without saving it on your filesystem.


Configuration
-------------
WAL-G uses [the usual PostgreSQL environment variables](https://www.postgresql.org/docs/current/static/libpq-envars.html) to configure its connection, especially including `PGHOST`, `PGPORT`, `PGUSER`, and `PGPASSWORD`/`PGPASSFILE`/`~/.pgpass`.

`PGHOST` can connect over a UNIX socket. This mode is preferred for localhost connections, set `PGHOST=/var/run/postgresql` to use it. WAL-G will connect over TCP if `PGHOST` is an IP address.

* `WALG_DISK_RATE_LIMIT`

To configure disk read rate limit during ```backup-push``` in bytes per second.

Concurrency values can be configured using:

* `WALG_DOWNLOAD_CONCURRENCY`

To configure how many goroutines to use during ```backup-fetch``` and ```wal-fetch```, use `WALG_DOWNLOAD_CONCURRENCY`. By default, WAL-G uses the minimum of the number of files to extract and 10.

* `WALG_DOWNLOAD_FILE_RETRIES`

To configure how many times failed file will be retried during ```backup-fetch``` and ```wal-fetch```, use `WALG_DOWNLOAD_FILE_RETRIES`. By default is set to 15.

* `WALG_DIRECT_IO`

An experimental feature that allows you to perform direct_io reads during a ```backup-push``` without flushing the disk cache. To activate it, set the value of the environment variable to `true`.

* `WALG_DIRECT_IO_BLOCK_COUNT`

Set number of disk blocks read and processed in a single batch with direct_io during a ```backup-push```. Default 32 blocks is 32 * 4kb = 128kb
single read. Larger reads reduce syscall CPU costs and improve throughput at the expense of higher memory consumption.

* `WALG_PREFETCH_DIR`

By default WAL prefetch is storing prefetched data in pg_wal directory. This ensures that WAL can be easily moved from prefetch location to actual WAL consumption directory. But it may have negative consequences if you use it with pg_rewind in PostgreSQL 13.
PostgreSQL 13 is able to invoke restore_command during pg_rewind. Prefetched WAL can generate false failure of pg_rewind. To avoid it you can either turn off prefetch during rewind (set WALG_DOWNLOAD_CONCURRENCY = 1) or place wal prefetch folder outside PGDATA. For details see [this pgsql-hackers thread](https://postgr.es/m/CAFh8B=kW8yY3yzA1=-w8BT90ejDoELhU+zho7F7k4J6D_6oPFA@mail.gmail.com).

* `WALG_UPLOAD_CONCURRENCY`

To configure how many concurrency streams to use during backup uploading, use `WALG_UPLOAD_CONCURRENCY`. By default, WAL-G uses 16 streams.

* `WALG_UPLOAD_DISK_CONCURRENCY`

To configure how many concurrency streams are reading disk during ```backup-push```. By default, WAL-G uses 1 stream.

* `TOTAL_BG_UPLOADED_LIMIT` (e.g. `1024`)

Overrides the default `number of WAL files to upload during one scan`. By default, at most 32 WAL files will be uploaded.

In daemon mode (without `WALG_USE_WAL_DELTA`), this bounds discovery batches to
`TOTAL_BG_UPLOADED_LIMIT - 1` candidates, not total background progress. After the
first WAL request, the daemon keeps draining ready segments independently of
further requests. Values at or below 1 disable background uploads. Periodic
directory passes rediscover failed uploads and late ready files behind the cursor.

* `WALG_PG_WAL_FULL_SCAN_INTERVAL` (default: `5s`)

Minimum interval between full `archive_status` directory scans by the background
uploader used by standalone `wal-push` and the legacy daemon WAL-delta path.
Contiguous WAL names are predicted and checked every 100 ms without listing the
directory. Gaps, other timelines and non-segment files may wait up to this interval
for discovery, plus time spent uploading an already discovered batch.
Set `0` to disable full-scan throttling and list the directory on every scan poll,
even when prediction finds a full batch. Values must be non-negative Go durations
(for example, `500ms` or `5s`). Invalid values disable background scanning with an
error in the log; foreground WAL uploads remain available.

* `WALG_SENTINEL_USER_DATA`

This setting allows backup automation tools to add extra information to JSON sentinel file during ```backup-push```. This setting can be used e.g. to give user-defined names to backups. Note: UserData must be a valid JSON string.

* `WALG_PREVENT_WAL_OVERWRITE`

If this setting is specified, during ```wal-push``` WAL-G will check the existence of WAL before uploading it. If the different file is already archived under the same name, WAL-G will return the non-zero exit code to prevent PostgreSQL from removing WAL.

* `WALG_DELTA_MAX_STEPS`

Delta-backup is the difference between previously taken backup and present state. `WALG_DELTA_MAX_STEPS` determines how many delta backups can be between full backups. Defaults to 0 (disabled).
Restoration process will automatically fetch all necessary deltas and base backup and compose valid restored backup (you still need WALs after start of last backup to restore consistent cluster).
Delta computation is based on ModTime of file system and LSN number of pages in datafiles.
Incremental backups record the exact parent identity in the sentinel's `DeltaFrom` field (also exposed as `delta_from` in detailed JSON metadata).

* `WALG_DELTA_ORIGIN`

To configure base for next delta backup (only if `WALG_DELTA_MAX_STEPS` is not exceeded). `WALG_DELTA_ORIGIN` can be LATEST (chaining increments), LATEST_FULL (for bases where volatile part is compact and chaining has no meaning - deltas overwrite each other). Defaults to LATEST.

* `WALG_FORCE_WAL_DELTA`

To prevent WAL-G from falling back to a full scan delta backup when it fails to download delta files.

* `WALG_TAR_SIZE_THRESHOLD`

To configure the size of one backup bundle (in bytes). Smaller size causes granularity and more optimal, faster recovering. It also increases the number of storage requests, so it can costs you much money. Default size is 1 GB (`1 << 30 - 1` bytes).

* `WALG_TAR_DISABLE_FSYNC`

Disable calling fsync after writing files when extracting tar files.

* `WALG_PG_WAL_SIZE`

To configure the wal segment size if different from the postgres default of 16 MB

* `WALG_UPLOAD_WAL_METADATA`

To upload metadata related to wal files. `WALG_UPLOAD_WAL_METADATA` can be INDIVIDUAL (generates metadata for all the wal logs) or BULK( generates metadata for set of wal files) 
Sample metadata file (000000020000000300000071.json)
```bash
{
    "000000020000000300000071": {
    "created_time": "2021-02-23T00:51:14.195209969Z",
    "date_fmt": "%Y-%m-%dT%H:%M:%S.%fZ"
    }
}
```
If the parameter value is NOMETADATA or not specified, it will fallback to default setting (no wal metadata generation)

* `WALG_ALIVE_CHECK_INTERVAL`

To control how frequently WAL-G will check if Postgres is alive during the backup-push. If the check fails, backup-push terminates.

Examples:
- `0` - disable the alive checks
- `1m` - check every 1 minute (default value)
- `10s` - check every 10 seconds
- `10m` - check every 10 minutes


* `WALG_STOP_BACKUP_TIMEOUT`

Timeout for the pg_stop_backup() call. By default, there is no timeout.

Examples:
- `0` - disable the timeout (default value)
- `10s` - 10 seconds timeout
- `10m` - 10 minutes timeout


Usage
-----

### ``backup-fetch``

When fetching base backups, the user should pass in the name of the backup and a path to a directory to extract to. If this directory does not exist, WAL-G will create it and any intermediate subdirectories.

```bash
wal-g backup-fetch ~/extract/to/here example-backup
```

WAL-G can also fetch the latest backup using:

```bash
wal-g backup-fetch ~/extract/to/here LATEST
```

WAL-G can fetch the backup that has the specific UserData (stored in backup metadata) using the `--target-user-data` flag or `WALG_FETCH_TARGET_USER_DATA` variable:
```bash
wal-g backup-fetch /path --target-user-data "{ \"x\": [3], \"y\": 4 }"
```

#### Reverse delta unpack

Beta feature: WAL-G can unpack delta backups in reverse order to improve fetch efficiency.

To activate this feature, do one of the following:


* set the `WALG_USE_REVERSE_UNPACK`environment variable
* add the --reverse-unpack flag
```bash
wal-g backup-fetch /path LATEST --reverse-unpack
```

#### Redundant archives skipping

With [reverse delta unpack](#reverse-delta-unpack) turned on, you also can turn on redundant archives skipping.
Since this feature involves both backup creation and restore process, in order to fully enable it you need to do two things:

1. Optional. Increases the chance of archive skipping, but may result in slower backup creation. [Enable rating tar ball composer](#rating-composer-mode) for `backup-push`.

2. Enable redundant backup archives skipping during backup-fetch. Do one of the following:

   * set the `WALG_USE_REVERSE_UNPACK` and `WALG_SKIP_REDUNDANT_TARS` environment variables
   * add the `--reverse-unpack` and `--skip-redundant-tars` flags

```bash  
wal-g backup-fetch /path LATEST --reverse-unpack --skip-redundant-tars
```

#### Partial restore (experimental)

During partial restore wal-g restores only specified databases' files. Use 'database' or 'database/namespace.table' as a parameter ('public' namespace can be omitted).  

```bash  
wal-g backup-fetch /path LATEST --restore-only=my_database,"another database",database/my_table
```

Note: Double quotes are only needed to insert spaces and will be ignored

Example:

`--restore-only=my_db,"another db"`

is equivalent to

`--restore-only=my_db,another" "db`

or even

`--restore-only=my_db,anoth"e"r" "d"b"`



Require files metadata with database names data, which is automatically collected during local backup. With remote backup this option does not work.   

Restores system databases and tables automatically.

Options `--skip-redundant-tars` and `--reverse-unpack` are set automatically.

Because of unrestored databases' or tables remains are still in system tables, it is recommended to drop them.

### ``backup-push``

#### Backup name reservation

On S3 and filesystem storage, WAL-G automatically reserves backup names to prevent
overwrites. A reserved name cannot be reused, even after a failed backup or
deletion. On a standby, retry after the restartpoint advances to a new WAL segment.

Upgrade all writers and cleanup jobs together. Exclude `backup_reservations/` from
lifecycle deletion and routine cleanup. S3-compatible storage must support
conditional writes.

When uploading backups to storage, the user should pass the Postgres data directory as an argument.

```bash
wal-g backup-push $PGDATA
```
WAL-G will check that command argument, environment variable PGDATA and config setting PGDATA are the same, if set.

If a backup is started from a standby server, WAL-G will monitor the timeline of the server. If a promotion or timeline change occurs during the backup, the data will be uploaded but not finalized, and WAL-G will exit with an error. The logs will contain the necessary information to finalize the backup, which can then be used if you clearly understand the risks.

Use the ``--wait-for-archive`` flag to wait until every WAL segment required to restore the backup has been uploaded to the selected storage. WAL-G waits before uploading the backup sentinel, so a backup is not reported as complete until its WAL is available. The wait can be interrupted by cancelling the command.

This option requires WAL archiving to be configured with WAL-G and to use the same storage destination as ``backup-push``. For S3, ``wal-push`` and ``backup-push`` must use the same bucket and prefix (``WALG_S3_PREFIX``). If WAL files are archived elsewhere, the wait will not complete.

The archive check accepts every supported WAL compression format and uncompressed files, regardless of the backup's compression setting. It tries the backup's compression extension first initially, then prefers the extension found for the previous WAL segment to reduce storage lookups.

With this flag, WAL-G disables PostgreSQL's own archive wait when stopping a local backup on PostgreSQL 10 or later, and when requesting a remote streaming backup. Local backups on older PostgreSQL versions retain the server-side wait because their stop-backup function does not support disabling it. Without the flag, PostgreSQL's archive-wait behavior is unchanged.

```bash
wal-g backup-push $PGDATA --wait-for-archive
```

``backup-push`` can also be run with the ``--permanent`` flag, which will mark the backup as permanent and prevent it from being removed by retention-based deletion.

#### Journal size (WAL volume) accounting

Run ``backup-push`` with the ``--count-journals`` flag to maintain a ``journal_<backup>`` object per backup in storage, tracking the volume of WAL accumulated between that backup and the next one. The size is computed from the actual storage object sizes of the archived WAL segments, so it correctly reflects compression, unlike an LSN-difference estimate.

```bash
wal-g backup-push $PGDATA --count-journals
```

Journal accounting is skipped for permanent backups (marked with ``--permanent``), since they are not expected to be removed.

``delete target`` and ``delete policy`` clean up the corresponding journal entry and update journal accounting. Other ``delete`` modes (``before``, ``retain``, ``retain-after``, ``everything``, ``garbage``) leave existing journals untouched.

#### Remote backup

WAL-G backup-push allows for two data streaming options:

1. Running directly on the database server as the postgres user, wal-g can read the database files from the filesystem. This option allows for high performance, and extra capabilities, such as partial restore or Delta backups.

   For uploading backups to S3 using streaming option 1, the user should pass in the path containing the backup started by Postgres as in:

   ```bash
   wal-g backup-push /backup/directory/path
   ```

2. Alternatively, WAL-G can stream the backup data through the postgres [BASE_BACKUP protocol](https://www.postgresql.org/docs/current/app-pgbasebackup.html). This allows WAL-G to stream the backup data through the tcp layer, allows to run remote, and allows WAL-G to run as a separate linux user. WAL-G does require a database connection with replication privileges. Do note that the BASE_BACKUP protocol does not allow for multithreaded streaming, and that Delta backup currently is not implemented.

   To stream the backup data, leave out the data directory. And to set the hostname of the postgres server, you can use the environment variable PGHOST, or the WAL-G argument --pghost.

   ```bash
   # Inline
   PGHOST=srv1 wal-g backup-push

   # Export
   export PGHOST=srv1
   wal-g backup-push

   # Use commandline option
   wal-g backup-push --pghost srv1
   ```

The remote backup option can also be used to:

* Run Postgres on multiple hosts (streaming replication), and backup with WAL-G using multihost configuration: ``wal-g backup-push --pghost srv1,srv2``
* Run Postgres on a windows host and backup with WAL-G on a linux host: ``PGHOST=winsrv1 wal-g backup-push``
* Schedule WAL-G as a Kubernetes CronJob

#### Rating composer mode

In the rating composer mode, WAL-G places files with similar updates frequencies in the same tarballs during backup creation. This should increase the effectiveness of `backup-fetch` [redundant archives skipping](#redundant-archives-skipping). Be aware that although rating composer allows saving more data, it may result in slower backup creation compared to the default tarball composer.

To activate this feature, do one of the following:

* set the `WALG_USE_RATING_COMPOSER`environment variable
* add the --rating-composer flag

```bash
wal-g backup-push /path --rating-composer
```

#### Copy composer mode

In the copy composer mode, WAL-G makes a full backup and copies unchanged tar files from previous full backup. In case when there are no previous full backup, `regular` composer is used.

To activate this feature, do one of the following:

* set the `WALG_USE_COPY_COMPOSER`environment variable
* add the --copy-composer flag

```bash
wal-g backup-push /path --copy-composer
```

#### Database composer mode

In the database composer mode, WAL-G separated files from different directories inside default tablespace and packs them in different tars. Designed to increase partial restore performance.

To activate this feature, do one of the following:

* set the `WALG_USE_DATABASE_COMPOSER` environment variable
* add the --database-composer flag

```bash
wal-g backup-push /path --database-composer
```


#### Backup without metadata

By default, WAL-G tracks metadata of the backed up files. If millions of files are backed up (typically in case of hundreds of databases and thousands of tables in each database), tracking this metadata alone would require GBs of memory.

If `--without-files-metadata` or `WALG_WITHOUT_FILES_METADATA` is enabled, WAL-G does not track metadata of the files backed up. This significantly reduces the memory usage on instances with `> 100k` files.

Limitations

* Cannot be used with `rating-composer`, `copy-composer`
* Cannot be used with `WALG_DELTA_MAX_STEPS` setting or `delta-from-user-data`, `delta-from-name` flags.

To activate this feature, do one of the following:

* set the `WALG_WITHOUT_FILES_METADATA`environment variable
* add the `--without-files-metadata` flag

```bash
wal-g backup-push /path --without-files-metadata
```

#### Create delta backup from specific backup
When creating delta backup (`WALG_DELTA_MAX_STEPS` > 0), WAL-G uses the latest backup as the base by default. This behaviour can be changed via following flags:

* `--delta-from-name` flag or `WALG_DELTA_FROM_NAME` environment variable to choose the backup with specified name as the base for the delta backup

* `--delta-from-user-data` flag or `WALG_DELTA_FROM_USER_DATA` environment variable to choose the backup with specified user data as the base for the delta backup

Examples:
```bash
wal-g backup-push /path --delta-from-name base_000000010000000100000072_D_000000010000000100000063
wal-g backup-push /path --delta-from-user-data "{ \"x\": [3], \"y\": 4 }"
```

When using the above flags in combination with `WALG_DELTA_ORIGIN` setting, `WALG_DELTA_ORIGIN` logic applies to the specified backup. For example:
```bash
list of backups in storage:
base_000000010000000100000040  # full backup
base_000000010000000100000046_D_000000010000000100000040  # 1st delta
base_000000010000000100000061_D_000000010000000100000046  # 2nd delta
base_000000010000000100000070  # full backup

export WALG_DELTA_ORIGIN=LATEST_FULL
wal-g backup-push /path --delta-from-name base_000000010000000100000046_D_000000010000000100000040

wal-g logs:
INFO: Selecting the backup with name base_000000010000000100000046_D_000000010000000100000040 as the base for the current delta backup...
INFO: Delta will be made from full backup.
INFO: Delta backup from base_000000010000000100000040 with LSN 140000060.
```

#### Page checksums verification
To enable verification of the page checksums during the backup-push, use the `--verify` flag or set the `WALG_VERIFY_PAGE_CHECKSUMS` env variable. If found any, corrupted block numbers (currently no more than 10 of them) will be recorded to the backup sentinel json, for example:
```json
...
"/base/13690/13535": {
"IsSkipped": true,
"MTime": "2020-08-20T21:02:56.690095409+05:00",
"IsIncremented": false
},
"/base/16384/16397": {
"CorruptBlocks": [
1
],
"IsIncremented": false,
"IsSkipped": false,
"MTime": "2020-08-21T19:09:52.966149937+05:00"
},
...
```

If you take the backup from a standby, make sure `full_page_writes` is enabled on the primary. Without it torn pages are neither detected nor repaired on filesystems where an 8KB write can be split, such as ext4 or XFS.

A page with a bad checksum is read a second time before it is reported: if it changed between the two reads, PostgreSQL was writing it, and the WAL holds a full page image that recovery replays. Set `WALG_VERIFY_PAGE_CHECKSUMS_RETRY=false` to report such a page at once. This only makes sense with `full_page_writes = off` on a filesystem where torn writes cannot happen, such as ZFS: there a page that keeps changing is corrupt rather than torn, and the re-read would hide it.

### ``wal-fetch``

When fetching WAL archives from S3, the user should pass in the archive name and the name of the file to download to. This file should not exist as WAL-G will create it for you.

WAL-G will also prefetch WAL files ahead of the asked WAL file. These files will be cached in `./.wal-g/prefetch` directory. Cached files older than the recently asked WAL file will be deleted from the cache, to prevent cache bloating. If a cached file is requested with `wal-fetch`, this will also remove it from the cache, but trigger caching of the new file.

```bash
wal-g wal-fetch example-archive new-file-name
```

This command is intended to be executed from the Postgres [restore_command](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-RESTORE-COMMAND) parameter.

Note: ``wal-fetch`` will exit with errorcode 74 (`EX_IOERR: input/output error, see sysexits.h for more info`) if the WAL-file is not available in the repository.
All other errors end in exit code 1, and should stop PostgreSQL rather than ending PostgreSQL recovery.
For PostgreSQL that should be any error code between 126 and 255, which can be achieved with a simple wrapper script.
Please see https://github.com/wal-g/wal-g/pull/1195 for more information.

### ``wal-push``

When uploading WAL archives to S3, the user should pass in the absolute path to where the archive is located.

```bash
wal-g wal-push /path/to/archive
```

This command is intended to be executed from the Postgres [archive_command](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-ARCHIVE-COMMAND) parameter.

### ``wal-show``

Show information about the WAL storage folder. `wal-show` shows all WAL segment timelines available in storage, displays the available backups for them, and checks them for missing segments.

* if there are no gaps (missing segments) in the range, final status is `OK`
* if there are some missing segments found, final status is `LOST_SEGMENTS`

```bash
wal-g wal-show
```

By default, `wal-show` shows available backups for each timeline. To turn it off, add the `--without-backups` flag.

By default, `wal-show` output is plaintext table. For detailed JSON output, add the `--detailed-json` flag.

### ``wal-verify``

Run series of checks to ensure that WAL segment storage is healthy. Available checks:

#### `integrity`
Ensure that there is a consistent WAL segment history for the cluster so WAL-G can perform a PITR for the backup. Essentially, it checks that all the WAL segments in the range `[oldest backup start segment, current cluster segment)` are available in storage. If no backups found, `[1, current cluster segment)` range will be scanned.
Additionally, you can specify your own timeline and LSN using the `--timeline` and `--lsn` flags. This is useful, for example, to ensure that a replica can be restored from the archive.
You can also specify the name of a particular backup to check using the --backup-name flag. In this case, it checks that all the WAL segments in the range `[backup with specified name start segment, current cluster segment)`."

![SegmentStatusIllustration](resources/wal_verify_segment_statuses.png)

In `integrity` check output, there are four statuses of WAL segments:

* `FOUND` segments are present in WAL storage
* `MISSING_DELAYED` segments are not present in WAL storage, but probably Postgres did not try to archive them via `archive_command` yet
* `MISSING_UPLOADING` segments are the segments which are not present in WAL storage, but looks like that they are in the process of uploading to storage
* `MISSING_LOST` segments are not present in WAL storage and not `MISSING_UPLOADING` nor `MISSING_DELAYED`

`ProbablyUploading` segments range size is taken from `WALG_UPLOAD_CONCURRENCY` setting.

`ProbablyDelayed` segments range size is controlled via `WALG_INTEGRITY_MAX_DELAYED_WALS` setting.  

Output consists of:

1. Status of `integrity` check:
    * `OK` if there are no missing segments 
    * `WARNING` if there are some missing segments, but they are not `MISSING_LOST` 
    * `FAILURE` if there are some `MISSING_LOST` segments
2. A list that shows WAL segments in chronological order grouped by timeline and status.

#### `timeline`
Check if the current cluster timeline is greater than or equal to any of the storage WAL segments timelines. This check is useful to detect split-brain conflicts. Please note that this check works correctly only if new storage created, or the existing one cleaned when restoring from the backup or performing `pg_upgrade` (see [Major version upgrade](#major-version-upgrade)).

Output consists of:

1. Status of `timeline` check:
    * `OK` if current timeline id matches the highest timeline id found in storage
    * `WARNING` if could not determine if current timeline matches the highest in storage
    * `FAILURE` if current timeline id is not equal to the highest timeline id found in storage
2. Current timeline id.
3. The highest timeline id found in WAL storage folder.

Usage:
```bash
wal-g wal-verify [space separated list of checks]
# For example:
wal-g wal-verify integrity timeline # perform integrity and timeline checks
wal-g wal-verify integrity # perform only integrity check
```

By default, `wal-verify` output is plaintext. To enable JSON output, add the `--json` flag.

Example of the plaintext output:
```bash
[wal-verify] integrity check status: OK
[wal-verify] integrity check details:
+-----+--------------------------+--------------------------+----------------+--------+
| TLI | START                    | END                      | SEGMENTS COUNT | STATUS |
+-----+--------------------------+--------------------------+----------------+--------+
|   3 | 00000003000000030000004D | 0000000300000004000000F0 |            420 |  FOUND |
|   4 | 0000000400000004000000F1 | 000000040000000800000034 |            836 |  FOUND |
+-----+--------------------------+--------------------------+----------------+--------+
[wal-verify] timeline check status: OK
[wal-verify] timeline check details:
Highest timeline found in storage: 4
Current cluster timeline: 4
```

Example of the JSON output:
```bash
{
   "integrity":{
      "status":"OK",
      "details":[
         {
            "timeline_id":3,
            "start_segment":"00000003000000030000004D",
            "end_segment":"0000000300000004000000F0",
            "segments_count":420,
            "status":"FOUND"
         },
         {
            "timeline_id":4,
            "start_segment":"0000000400000004000000F1",
            "end_segment":"000000040000000800000034",
            "segments_count":836,
            "status":"FOUND"
         }
      ]
   },
   "timeline":{
      "status":"OK",
      "details":{
         "current_timeline_id":4,
         "highest_storage_timeline_id":4
      }
   }
}
```

### ``wal-receive``

Receive WAL stream using PostgreSQL [streaming replication](https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION) and push to the storage.

You can set `WALG_SLOTNAME` variable to define the [replication slot](https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION-SLOTS) name to be used (defaults to `walg`). The slot name can only consist of the following characters: [0-9A-Za-z_].
When uploading WAL archives to S3, the user should pass in the absolute path to where the archive is located.

```bash
wal-g wal-receive
```


### ``wal-send``

The counterpart of ``wal-receive``: serve the WAL stored in the archive to connecting
clients (a standby, `pg_receivewal`, etc.) over the PostgreSQL
[streaming replication](https://www.postgresql.org/docs/current/protocol-replication.html)
protocol. This effectively turns WAL-G into a read-only "primary" fed by the WAL archive.

```bash
wal-g wal-send [--address 127.0.0.1:8000] [--poll-interval 5s]
```

Flags:
* `--address` — address to listen replication connections on
  (default `127.0.0.1:8000`: the server serves WAL with trust auth and no TLS,
  so it binds to the loopback interface unless an address is given explicitly);
* `--poll-interval` — how often to poll the storage for new WAL segments and
  send keepalive messages to idle clients (default `5s`).

Notes:
* trust authentication, no TLS; replication slots are accepted and ignored —
  the WAL is served from the storage as-is;
* `IDENTIFY_SYSTEM` takes the system identifier from the latest backup sentinel
  and reports the newest compatible archived timeline and that timeline's WAL end;
* WAL segments use direct object access. Identifying the archive head lists
  the WAL folder, which can contain millions of retained WAL objects. Explicit
  `IDENTIFY_SYSTEM`/`START_REPLICATION` requests share a cache for the poll
  interval. While waiting for missing WAL, streams also refresh the archive
  identity every 12 poll intervals (one minute by default), shared across all
  connections, so live promotion discovery does not require a `.partial` file.
  The retained catalog contains one entry per timeline;
* timeline transitions require a readable, valid history file and a fork point
  compatible with the requested LSN. The server ends COPY at that point and
  reports the immediate successor timeline and switch LSN. Standard clients can
  request the next timeline on the same connection. An unavailable history file
  never authorizes a transition;
* `SHOW data_directory_mode` and `SHOW wal_segment_size` support stock
  `pg_receivewal`. Set `WALG_TEST_PG_BIN` to a PostgreSQL `bin` directory to run
  the opt-in stock-client and real-standby tests in `TestWalSend*`. Docker CI
  runs them with the race detector on PostgreSQL 14–19 via
  `docker/pg_tests/scripts/tests/wal_send_stock_clients_test.sh`.
  `TestWalSendCLIStandby` additionally requires `WALG_TEST_WALG_BIN` and
  `WALG_TEST_CLI_CONFIG` (a self-contained S3 or filesystem config with a PGP key).
  It runs backup/restore and streaming through the CLI with encrypted LZ4 WAL;
  Docker CI supplies the S3 service via `wal_send_cli_test.sh` and repeats the
  CLI recovery with 64 MiB WAL on PostgreSQL 14–19. Regular unit CI also checks
  64 MiB prefetch and the WAL filename rollover at `1/0`.


### ``backup-mark``

Backups can be marked as permanent to prevent them from being removed when running retention-based deletion. Backup permanence can be altered via this command by passing in the name of the backup (retrievable via `wal-g backup-list --pretty --detail --json`), which will mark the named backup and all previous related backups as permanent. The reverse is also possible by providing the `-i` flag.

```bash
wal-g backup-mark example-backup -i
```


### ``catchup-push``

To create a catchup incremental backup, the user should pass the path to the master Postgres directory and the LSN of the replica
for which the backup is created.

Steps:
1) Stop replica
2) Get replica LSN (for example using pg_controldata command)
3) Start uploading incremental backup on master.

``` bash
wal-g catchup-push /path/to/master/postgres --from-lsn replica_lsn
```

LSN can be passed either in PostgreSQL format (as printed by `pg_controldata`, e.g. `0/EDA81980`) or as a decimal number (e.g. `3987216768`).


### ``catchup-fetch``

To accept catchup incremental backup created by `catchup-push`, the user should pass the path to the replica Postgres
directory and name of the backup.

``` bash
wal-g catchup-fetch /path/to/replica/postgres backup_name
```


### ``catchup-send`` and ``catchup-recieve``

These commands are used in conjunction to catchup lagging replica. On a standby you should run ``catchup-recieve``, then on a primary ``catchup-send``. Standby Postgres must be stopped during this procedure.

``` bash
wal-g catchup-receive ${PGDATA_STANDBY} 1337 &

wal-g catchup-send ${PGDATA_PRIMARY} hostname:1337
```


### ``copy``

This command copies restorable backup closures between storages without decrypting, decompressing, recompressing, or re-encrypting their payload objects. Existing destination objects with the same path and size are skipped. For example, `wal-g copy --from=config_from.json --to=config_to.json` copies all backups and their exact-restore WAL.

Planning lists selected backup payload prefixes and the WAL directory, not the
entire source storage. Destination checks use HEAD/stat only for planned keys.
WAL/history discovery still enumerates the WAL directory, which can be large.

`--with-history` synchronizes continuous WAL from the selected backup recovery point through the latest archived WAL visible when the command starts. The command is resumable: run it again later to add newly archived WAL without retransferring existing immutable objects.

In both modes, timeline history files with IDs below the first required WAL's timeline are omitted: the starting timeline's history already contains its ancestry. That timeline's history and all later history files are retained so recovery can discover later timelines with `recovery_target_timeline=latest`. Unrecognized history filenames are retained conservatively. Selection uses filenames without opening or decrypting the files.

Set `WALG_DISASTER_COPY=true` in the environment, the main configuration, or either storage configuration to overwrite destination objects whose sizes differ from the source, including zero-byte objects. Each planned replacement is logged with both sizes. Equal-sized immutable objects are still skipped. The default is `false`, which rejects size conflicts before transferring any objects.

Disaster mode also allows matching transfer errors to be logged as warnings while copying continues. `WALG_DISASTER_COPY_SKIP_ERRORS_FOR_FILES` controls which source object paths may have their transfer errors skipped; it does not restrict which size conflicts are overwritten. Its database-specific default matches timeline history files, including compressed files:

```yaml
WALG_DISASTER_COPY_SKIP_ERRORS_FOR_FILES: '^wal_005/[^/]+\.history(?:\.(?:br|gz|lz4|lzma|lzo|zst))?$'
```

An explicit pattern in `--to` takes precedence over `--from`, then the main config/environment and the database default. An empty pattern disables transfer-error skipping but still allows conflicting objects to be overwritten; an invalid pattern fails the command when disaster mode is enabled. Retryable transfer failures are skipped only after exhausting the configured retries; permanent matching transfer failures are skipped immediately. Transfer errors for unmatched objects and cancellation remain fatal, including during replacement of conflicting objects.

Disaster-mode completion does not guarantee recovery. Same-timeline recovery may succeed without a history file, but a missing target history file can prevent startup, and a gap in history files can prevent `latest` from discovering later timelines. Normal mode continues to fail on transfer errors after applicable retries.

Flags:

- `-b, --backup-name string` Copy specific backup
- `-f, --from string` Storage config from where should copy backup
- `-t, --to string` Storage config to where should copy backup
- `-w, --with-history` Synchronize WAL through the latest continuous archive

### Delete retention ordering and ``--use-sentinel-time``

For PostgreSQL, ``wal-g delete retain`` and ``wal-g delete before`` sort backups using the **timeline** and WAL **segment number** parsed from the backup name (``base_<timeline>...``) unless you change that behavior.

With the ``--use-sentinel-time`` flag, WAL-G orders backups by **start time** from each backup's metadata. If metadata cannot be read for some backups, WAL-G **falls back** to timeline and segment ordering.

In this mode, leftovers of failed or partially deleted backups are not deleted, because WAL-G cannot distinguish them from a backup that is being created by a concurrent ``backup-push`` ([#1288](https://github.com/wal-g/wal-g/issues/1288)). ``delete garbage`` ignores this flag and always uses timeline and segment ordering.

Name order differs from time order when backups of different clusters share one storage path, for example after a major version upgrade. This flag does not make such a shared path safe: see [Major version upgrade](#major-version-upgrade).

```bash
wal-g delete retain FULL 5 --use-sentinel-time --confirm
```

### ``delete policy`` (PostgreSQL)

Use a separate YAML or JSON file to combine retention rules in a single deletion plan.
For example, in `retention.yaml`:

```yaml
version: 1
recovery_window: 14d
retain:
  full: 4
  daily: 7
  weekly: 5
  monthly: 12
```

```bash
wal-g delete policy --file retention.yaml           # preview KEEP, DELETE and the WAL boundary
wal-g delete policy --file retention.yaml --confirm # recompute and execute
```

Rules **add** backups to the keep set. All use backup finish time. Permanent backups
are always kept and never count towards a rule. WAL-G also keeps all incremental
ancestors of every retained backup, including permanent deltas.

| Rule | Non-permanent backups kept |
| --- | --- |
| `recovery_window: 14d` | The newest backup finished strictly before the start of the window, and all later backups. |
| `retain.within: 24h` | All backups finished at or after the cutoff, without an extra backup before it. |
| `retain.full: 4` | The four newest full backups and everything since the oldest of them. |
| `retain.last: 5` | The five newest backups, extending the range back to their required full backups. |
| `retain.daily`, `weekly`, `monthly`, `yearly` | The newest backup in each of the last N non-empty UTC periods. The current period counts only if it has a non-permanent backup. Weeks start on Monday (ISO). |

Specify version 1 and at least one rule. Counts are positive decimal integers. Durations
use 1–99999 hours (`h`) or 24-hour days (`d`). Do not use leading zeros. Finish-time
ties at a cutoff or within a calendar period keep all tied backups. Preview shows
the matching rules for each kept backup.

At least one non-permanent backup must exist and remain. There is no force override.
If there are too few backups for `full` or `last`, or none finished strictly before
the start of `recovery_window`, WAL-G keeps **all** backups and WAL. Provided the
other checks pass, it warns and exits successfully, even with `--confirm`. This lets
a scheduled policy run while a new cluster accumulates backup history.

Use an isolated prefix for a single cluster and timeline. Select one destination with
`--target-storage` or `WALG_TARGET_STORAGE` if several are configured. Run during a
maintenance window without concurrent backups, restores, backup marking or deletions.
The command takes no lock. It stops on unknown dependencies, protection, system
identifier or required WAL boundaries.

After promotion, the first backup on a new timeline will block policy deletion
if any backup on the old timeline remains, including a permanent one. Pause the
job, configure a separate prefix for new backups and WAL, and verify a new full
backup before resuming the job there. Preserve the old prefix for restores that
still need its history. The policy does not follow timeline branches.

Each non-permanent backup needs a readable `metadata.json` with its protection
status and finish time. A version 2 stop sentinel alone can establish protection
only when it records a permanent backup. A later `backup-mark` can change the
status in `metadata.json` without updating the sentinel.

The configured WAL segment size (`WALG_PG_WAL_SIZE`, in MiB) must agree with the
recorded WAL boundaries of every backup, including deletion targets. At least one
backup must identify the size unambiguously. This allows backups in segment zero
whose boundaries alone match several sizes.

Preview does not connect to PostgreSQL or list the WAL archive. It lists the backup
directory once (a few entries per backup) and reads each published backup's sentinel
and metadata. For each unpublished `base_*` prefix, it looks for the first object,
including versions. Empty directories are harmless.

With targets, confirmation also lists the backup directory for object versions,
journals and sentinel removal verification. It walks each target's payload versions
once and checks that none remain after deletion. It scans the entire WAL archive
once (potentially millions of keys), and possibly again for journal accounting.
With no targets it changes nothing, even if an earlier run left WAL cleanup unfinished.

WAL-G protects the WAL range from the earliest required ordinary backup or ancestor
onward, plus permanent backup intervals, history files and unknown timelines.
Keeping an old monthly backup can therefore retain a long WAL history. The policy
does not check for existing gaps in the archive or guarantee recovery to the present.

#### Interrupted deletion and unpublished backups

Save the deletion inventory, including the storage, prefix and exact target names.
Deletion removes sentinels before backup data. After an interruption, a non-empty
backup prefix without a sentinel can also be an active upload or a backup with a
lost sentinel. Both preview and confirmation stop and list these names. WAL-G does
not automatically resume deletion.

First rule out active writers and check whether a missing sentinel should be
recovered. Only for verified leftovers, preview cleanup on the **same storage and
prefix** with `wal-g delete target --allow-broken <exact-backup-name> ...`.
This separate command can delete permanent backups and known dependents. Check
the entire inventory and warnings before adding `--confirm`. For an interruption
during WAL cleanup, preview the saved targets with `--delete-unused-logs` as well.
Cleanup may defer WAL deletion if the remaining boundaries are unclear. Rerun the
policy preview after cleanup.

### ``delete garbage``

By default, any S3 deletion error fails cleanup. Add `--skip-locked-wal` to
defer only WAL segment versions with [confirmed S3 Object Lock protection](STORAGES.md#s3).
For example, `wal-g delete garbage ARCHIVES --confirm --skip-locked-wal`
leaves protected versions for the next cleanup. Dry runs do not check lock metadata.

Deletes outdated WAL archives and backups leftover files from storage, e.g. unsuccessfully backups or partially deleted ones. Will remove all non-permanent objects before the earliest non-permanent backup. This command is useful when backups are being deleted by the `delete target` command.

If there are no non-permanent backup in storage, command won`t delete anything. To bypass this check, and delete garbage anyway, use ``--without-backup-check`` flag.

Usage:
```bash
wal-g delete garbage           # Deletes outdated WAL archives and leftover backups files from storage
wal-g delete garbage ARCHIVES      # Deletes only outdated WAL archives from storage
wal-g delete garbage BACKUPS       # Deletes only leftover (partially deleted or unsuccessful) backups files from storage
```

The `garbage` target can be used in addition to the other targets, which are common for all storages.

### ``wal-restore``

Restores the missing WAL segments that will be needed to perform pg_rewind from storage. The current version supports only local clusters.

Usage:
```bash
wal-g wal-restore path/to/target-pgdata path/to/source-pgdata
```

### ``daemon``

Long-running process that archives and fetches WAL segments in response to commands sent over a UNIX socket. The daemon stays warm so PostgreSQL avoids paying WAL-G's startup cost (config reload, storage connect) once per WAL segment.

Usage:
```bash
wal-g daemon path/to/socket
```

Configuration:

* `WALG_DAEMON_WAL_UPLOAD_TIMEOUT`

Per-archive request and per-upload time limit. Default `60s`. Background uploads have
their own deadline starting when they begin; they are not cancelled by a client disconnect.

Without `WALG_USE_WAL_DELTA`, the daemon maintains a shared archival pipeline across
requests. A successful reply waits for the requested WAL and its metadata, not unrelated
background uploads. At most `WALG_UPLOAD_CONCURRENCY` WAL uploads run concurrently;
at most `WALG_UPLOAD_CONCURRENCY - 1` are speculative. Completed uploads are recorded
in the existing archive status manager and survive daemon restarts. Failed uploads are
not acknowledged. Background failures are retried with a short delay; PostgreSQL can
retry a failed foreground request immediately.

Next WAL names are predicted arithmetically and checked for `.ready` status. A bounded,
streaming directory scan handles gaps and periodically revisits failures and late ready
files. Lower WAL filenames are preferred, extending sequential discovery before a farther
listed WAL. Known failed uploads are retried before newer WALs once their retry delay
expires. After each lookahead batch, the daemon checks the next batch before retrying
later WALs. Other workers can continue past an upload that is still running or waiting
for retry; completion order is not guaranteed.
When directory reconciliation is due, the daemon drains its current bounded batch
before extending sequential lookahead again, including during an open directory pass.
Directory passes are separated by at least five seconds. Storage selection is repeated for each new upload
using the existing multi-storage health cache; in-flight uploads are not moved between
storages. Standalone `wal-push` and WAL delta mode retain their batch lifecycle.

##### ``walg-daemon-client``

Lightweight CLI in [`cmd/daemonclient`](https://github.com/wal-g/wal-g/tree/master/cmd/daemonclient), built via `make build_client`. Intended to be invoked from [`archive_command`](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-ARCHIVE-COMMAND) and [`restore_command`](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-RESTORE-COMMAND), so PostgreSQL forks the small client per segment instead of the full `wal-g` binary.

Usage:
```bash
walg-daemon-client socket command [command_args] [-timeout duration] [-connection-timeout duration]
```

Commands:
- `wal-push wal_filepath` — relays to `wal-g wal-push`
- `wal-fetch wal_name destination_filename` — relays to `wal-g wal-fetch`. On a missing archive, exits `74` (`EX_IOERR`) so PostgreSQL keeps recovering rather than treating it as fatal; matches `wal-fetch` behaviour, see [PR #1195](https://github.com/wal-g/wal-g/pull/1195).

`postgresql.conf` example:
```conf
archive_mode = on
archive_command = 'walg-daemon-client /var/run/wal-g.sock wal-push %f'
restore_command = 'walg-daemon-client /var/run/wal-g.sock wal-fetch %f %p'
```

##### ``walg_archive``

PostgreSQL extension hosted at https://github.com/wal-g/walg_archive. Targets PostgreSQL 15+ via the [`archive_library`](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-ARCHIVE-LIBRARY) GUC, replacing `archive_command` shell invocation with an in-process callback. Build it from that repo, install the resulting `.so`, then in `postgresql.conf`:
```conf
archive_mode = on
archive_library = 'walg_archive'
walg_archive.walg_socket = '/var/run/wal-g.sock'
```
`walg_archive.walg_socket` must point at the same path passed to `wal-g daemon`.

pgBackRest backups support (beta version)
-----------
### ``pgbackrest backup-list``

List pgbackrest backups.

Usage:
```bash
wal-g pgbackrest backup-list [--pretty] [--json] [--detail]
```

### ``pgbackrest backup-fetch``

Fetch pgbackrest backup. For now works only with full backups, incr and diff backups are not supported.

Usage:
```bash
wal-g pgbackrest backup-fetch path/to/destination-directory backup-name
```

### ``pgbackrest wal-fetch``

Fetch wal file from pgbackrest backup

Usage:
```bash
wal-g pgbackrest wal-fetch example-archive new-file-name
```

### ``pgbackrest wal-show``

Show wal files from pgbackrest backup

Usage:
```bash
wal-g pgbackrest wal-show
```

[Information about failover storages configuration](FailoverStorages.md)

Major version upgrade
---------------------

Keep backups and WAL of the old and the new cluster apart: after a major version upgrade, change the bucket or add the major version to the storage prefix (for example, `WALG_S3_PREFIX`):

```bash
WALG_S3_PREFIX=s3://bucket/cluster/pg16   # before the upgrade
WALG_S3_PREFIX=s3://bucket/cluster/pg17   # after the upgrade
```

Change the path on all nodes of the cluster and in every job that runs WAL-G (`archive_command`, `restore_command`, backup and delete jobs) before the new cluster starts archiving WAL. The first `backup-push` to an empty path makes a full backup.

### Why not keep the old path

`pg_upgrade` starts the new cluster on timeline 1 with a new system identifier. If both clusters share one path:

- Delta `backup-push` fails with `Current database and database of base backup are not equal.` until a full backup is made.

If the old cluster was on a timeline above 1, the new backups and WAL sort before the old ones by name:

- `delete retain` and `delete before` delete the new backups and WAL ([#636](https://github.com/wal-g/wal-g/issues/636)).
- `delete garbage` deletes the new backups and WAL while backups of the old cluster remain ([#2896](https://github.com/wal-g/wal-g/issues/2896)).
- History files (`NNNNNNNN.history`) of the old cluster remain in storage and are never overwritten, so archiving, promote and standby recovery can fail.

`--use-sentinel-time` fixes only `delete retain` and `delete before`.

### Backups of the old cluster

Backups and WAL of the old cluster stay in the old path. To list or restore them, pass the old path to each command, or create a separate configuration file with the old path and pass it with `--config`:

```bash
WALG_S3_PREFIX=s3://bucket/cluster/pg16 wal-g backup-list --detail
wal-g --config /etc/wal-g/pg16.json backup-fetch /path/to/restore LATEST
```

> **Warning:** do not change the path in the main WAL-G configuration, even temporarily. `archive_command` uses the same configuration, so WAL of the new cluster immediately starts going to the old path, and the WAL archive in the new path gets a gap.

Start a restored backup with the binaries of the old major version. For point-in-time recovery, use the old path in `restore_command` as well.

When the old backups are no longer needed, delete the old path. If you use [failover storages](FailoverStorages.md), `WALG_S3_PREFIX` changes only the primary storage, so use a separate configuration file with the old paths for all storages. Run the command without `--confirm` first and check that it lists only objects of the old cluster:

```bash
WALG_S3_PREFIX=s3://bucket/cluster/pg16 wal-g delete everything FORCE
```

Delete commands also process nested paths. If the new path is inside the old one (for example, old `s3://bucket/cluster` and new `s3://bucket/cluster/pg17`), do not run any `delete` command on the old path, including `delete garbage`: it would delete the backups and WAL of the new cluster too.

If your storage supports lifecycle (expiration) rules, a good practice is to set one with an age well above your backup retention period. Then the old path is cleaned up without any extra steps. Be aware that this rule also deletes permanent backups (marked with [`backup-mark`](#backup-mark)).

Playground
-----------
If you prefer to use a Docker image, you can directly test WAL-G with this [playground](https://github.com/stephane-klein/playground-postgresql-walg).

Please note, that is a third-party repository, and we are not responsible for it to always work correctly.
