# WAL-G for Greenplum and Cloudberry

You can use WAL-G as a tool for making encrypted, compressed physical Greenplum/Cloudberry backups and push/fetch them to/from the remote storage without saving it on your filesystem.

### Supported versions

WAL-G works with Greenplum 6.19+ and Cloudberry 2.0+.

**Limitations:** Cloudberry PAX-storage haven't been tested yet.

Configuration
-------------
WAL-G for Greenplum understands the basic configuration options that are [supported by the WAL-G for Postgres](PostgreSQL.md#Configuration), except the advanced features such as remote backups and catchup backups.

To configure the backups, the user needs to do two things on each segment host:

1. Create the [configuration file](Greenplum.md#configuration-file)
2. Configure the [WAL archiving](Greenplum.md#wal-archiving)

[Information about failover storages configuration](FailoverStorages.md)

#### Configuration file
Unlike the WAL-G for Postgres, a config file is a must. It must be placed in the same location on each cluster host, for example, `/etc/wal-g/wal-g.yaml`. Sample configuration file:

```yaml
~ # cat /etc/wal-g/wal-g.yaml
PGDATABASE: "postgres"
WALE_S3_PREFIX: "s3://some/s3/prefix/"
WALG_NETWORK_RATE_LIMIT: 8388608
PGPASSFILE: "/home/gpadmin/.pgpass"
WALG_GP_LOGS_DIR: "/var/log/greenplum"
AWS_ACCESS_KEY_ID: "aws_access_key_id"
WALG_UPLOAD_CONCURRENCY: 5
WALG_PGP_KEY_PATH: "/path/to/PGP_KEY"
WALG_DOWNLOAD_CONCURRENCY: 5
WALG_DOWNLOAD_FILE_RETRIES: 15
WALE_GPG_KEY_ID: "gpg_key_id"
WALG_DISK_RATE_LIMIT: 167772160
PGUSER: "gpadmin"
GOMAXPROCS: 6
PGHOST: "localhost"
AWS_ENDPOINT: "https://s3-endpoint.host.name"
AWS_SECRET_ACCESS_KEY: "aws_secret_access_key"
WALG_COMPRESSION_METHOD: "brotli"
```

#### WAL archiving
Also, WAL archiving must be configured on each segment primary. Archive command must contain the `--content-id` flag with the content ID of the segment.
```bash
$ vim postgresql.conf
…
wal_level = archive
archive_mode = on	
archive_command = '/usr/bin/wal-g seg wal-push %p --content-id=-1 --config /etc/wal-g/wal-g.yaml'
… 
```

#### Add extension gp_pitr
The Point-in-Time Recovery (PITR) functionality is a core feature of Greenplum and Cloudberry Databases. It enables recovery to a specific moment in time.
In Greenplum 6 it works as extension that should be enabled:
```sql
create extension if not exists gp_pitr;
```
In Cloudberry it works without additional configuration.

Usage
-----

### ``backup-push``

On S3 and filesystem storage, segment backups automatically use
[backup name reservations](PostgreSQL.md#backup-name-reservation).
Names are reserved separately for each segment.

After the successful configuration, use the `backup-push` command from the coordinator host to create a new backup.  

```bash
wal-g backup-push --config=/path/to/config.yaml
```

#### Delta backups

* `WALG_DELTA_MAX_STEPS`

Delta-backup is the difference between previously taken backup and present state. `WALG_DELTA_MAX_STEPS` determines how many delta backups can be between full backups. Defaults to 0.
Restoration process will automatically fetch all necessary deltas and base backup and compose valid restored backup (you still need WALs after start of last backup to restore consistent cluster).

Delta computation is based on ModTime of file system and LSN number of pages in datafiles for heap relations and on ModCount + EOF combination for AO/AOCS relations.

* `WALG_GP_AO_DELTA` (default: `true`)

Set this option to `false` on the coordinator to disable AO and AOCS increments on every segment.
Changed AO files are stored in full.
Below `WALG_GP_AOSEG_SIZE_THRESHOLD`, WAL-G skips a file if it was backed up in tar and its modification time matches the parent backup.
Otherwise WAL-G writes the entire file to tar.
Unchanged complete objects in shared AO storage remain eligible for deduplication.
Heap relations follow the usual delta backup rules.

##### Create a backup with heap-only deltas

Run the following command on the coordinator to enable heap deltas and disable AO/AOCS deltas.

```bash
WALG_DELTA_MAX_STEPS=1 \
WALG_GP_AO_DELTA=false \
wal-g backup-push --config=/path/to/config.yaml
```

With the default base selection, the first run against an empty repository automatically creates a full backup.
With `WALG_DELTA_MAX_STEPS=1`, the second run creates a heap-only delta, the third creates a full backup, and the pattern repeats.
If the latest backup is already an eligible full backup, the command creates a heap-only delta immediately.

Use `--full` to force a new full backup and start a new chain.

```bash
wal-g backup-push --full --config=/path/to/config.yaml
```

##### Create delta from specific backup
When creating delta backup (`WALG_DELTA_MAX_STEPS` > 0), WAL-G uses the latest backup as the base by default. This behaviour can be changed via following flags:

* `--delta-from-name` flag or `WALG_DELTA_FROM_NAME` environment variable to choose the backup with specified name as the base for the delta backup

* `--delta-from-user-data` flag or `WALG_DELTA_FROM_USER_DATA` environment variable to choose the backup with specified user data as the base for the delta backup

Examples:
```bash
wal-g backup-push --delta-from-name backup_name --config=/path/to/config.yaml
wal-g backup-push --delta-from-user-data "{ \"x\": [3], \"y\": 4 }" --config=/path/to/config.yaml
```

* `WALG_FORCE_WAL_DELTA`

To prevent WAL-G from falling back to a full scan delta backup when it fails to download delta files.

#### Journal size (WAL volume) accounting

Run ``backup-push`` with the ``--count-journals`` flag to track the volume of WAL accumulated between one backup and the next one. The size is computed from the actual storage object sizes of the archived WAL segments, so it correctly reflects compression, unlike an LSN-difference estimate.

```bash
wal-g backup-push --count-journals --config=/path/to/config.yaml
```
Journal accounting is skipped for permanent backups (marked with ``--permanent``), since they are not expected to be removed and don't take part in WAL retention planning.

Currently, only ``delete target`` cleans up and re-merges the corresponding journal entries when a backup is removed; other ``delete`` modes (``before``, ``retain``, ``everything``, ``garbage``) leave existing journals untouched.

### ``backup-mark``

Marks a cluster backup as permanent or impermanent. Permanent backups are protected from the `delete` commands, together with the WAL required to restore them.

```bash
wal-g backup-mark backup --config=config.yaml

wal-g backup-mark backup --impermanent --config=config.yaml
```

* `--impermanent`, `-i` marks the backup impermanent (by default it is marked permanent).

A backup can also be created permanent from the start with `backup-push --permanent`.

### ``backup-fetch``

When fetching base backups, the user should pass in the cluster restore configuration and the name of the backup.
```bash
wal-g backup-fetch backup_20211202T011501Z --restore-config=/path/to/restore_cfg.json --config=/path/to/config.yaml
```

WAL-G can also fetch the latest backup:

```bash
wal-g backup-fetch LATEST --restore-config=/path/to/restore_cfg.json --config=/path/to/config.yaml
```

### ``copy``

Copies a cluster backup, every coordinator/segment backup chain, and the WAL required for its cluster restore point without transforming payload objects:

```bash
wal-g copy --from=config_from.yaml --to=config_to.yaml --backup-name=LATEST
```

Planning lists only the selected backup payload prefixes and their segment WAL
directories, not the entire storage. Shared AO/PAX objects are looked up by keys
from the selected manifests. Destination checks use bounded concurrent HEAD/stat
requests for planned objects, without listing the destination.
`WALG_COPY_STAT_CONCURRENCY` (default 4) limits these requests and the shared
AO/PAX lookups.
WAL directories can still be large: this does not yet remove WAL/history
enumeration or bound the in-memory plan independently of the selected data.

`--with-history` extends every coordinator/segment WAL stream through the LSN recorded by the newest cluster-wide restore point. WAL-G publishes restore-point metadata only after all referenced streams are present. Repeating the command later adds newly archived WAL and restore points while skipping immutable objects already present at the destination with the same path and size.

In both modes, history files with IDs below each coordinator/segment stream's first required WAL timeline are omitted. That timeline's history contains its ancestry; its history and all later history files are retained for `recovery_target_timeline=latest` discovery. The lower bound is independent for each stream. Unrecognized history filenames are retained conservatively, and selection does not open or decrypt the files.

Set `WALG_DISASTER_COPY=true` in the environment, the main configuration, or either storage configuration to overwrite destination objects whose sizes differ from the source, including zero-byte objects. Each planned replacement is logged with both sizes. Equal-sized immutable objects are still skipped. The default is `false`, which rejects size conflicts before transferring any objects.

Disaster mode also allows matching transfer errors to be logged as warnings while copying continues. `WALG_DISASTER_COPY_SKIP_ERRORS_FOR_FILES` controls which source object paths may have their transfer errors skipped; it does not restrict which size conflicts are overwritten. Its database-specific default matches timeline history files, including compressed files:

```yaml
WALG_DISASTER_COPY_SKIP_ERRORS_FOR_FILES: '^segments_005/seg-?[0-9]+/wal_005/[^/]+\.history(?:\.(?:br|gz|lz4|lzma|lzo|zst))?$'
```

An explicit pattern in `--to` takes precedence over `--from`, then the main config/environment and the database default. An empty pattern disables transfer-error skipping but still allows conflicting objects to be overwritten; an invalid pattern fails the command when disaster mode is enabled. Retryable transfer failures are skipped only after exhausting the configured retries; permanent matching transfer failures are skipped immediately. Transfer errors for unmatched objects and cancellation remain fatal, including during replacement of conflicting objects.

Disaster-mode completion does not guarantee recovery: every coordinator/segment must reach the common restore point. Missing history files can prevent startup or make `latest` miss later timelines, even if other segments start successfully. Normal mode continues to fail on transfer errors after applicable retries.

Cluster restore configuration declares destination host, directory, and port for each segment.  Sample restore configuration:
```json
{
        "segments": {
                "-1": {
                        "hostname": "gp6master",
                        "port": 5432,
                        "data_dir": "/gpdata/master/gpseg-1"
                },
                "0": {
                        "hostname": "gp6segment1",
                        "port": 6000,
                        "data_dir": "/gpdata/primary/gpseg0"
                },
                "1": {
                        "hostname": "gp6segment1",
                        "port": 6001,
                        "data_dir": "/gpdata/primary/gpseg1"
                }
        }
}
```

WAL-G can fetch the backup with specific UserData (stored in backup metadata) using the `--target-user-data` flag or `WALG_FETCH_TARGET_USER_DATA` variable:
```bash
wal-g backup-fetch --target-user-data "{ \"x\": [3], \"y\": 4 }" --restore-config=/path/to/restore_config.json --config=/path/to/config.yaml
```

WAL-G can fetch the backup onto the specific restore point using the `--restore-point` flag:
```bash
wal-g backup-fetch [OPTIONAL_BACKUP_NAME] --restore-point restore_point_name --restore-config=/path/to/restore_config.json --config=/path/to/config.yaml
```
- If backup name is specified, WAL-G will also check if the requested restore point is created after the backup end timestamp.
- If backup name is not specified, WAL-G will choose the closest backup to the restore point.

WAL-G can fetch the backup onto the restore point closest to the specific time using the `--restore-point-ts` flag:
```bash
wal-g backup-fetch [OPTIONAL_BACKUP_NAME] --restore-point-ts "2022-07-05T01:01:50Z" --restore-config=/path/to/restore_config.json --config=/path/to/config.yaml
```

#### Partial restore
`--content-ids` flag allows to perform the fetch operations only on some specific segments. This might be useful when the backup-fetch operation is completed successfully on all segments except the few ones so the DBA or script can semi-automatically complete the failed backup fetch. For example:
```bash
wal-g backup-fetch LATEST --content-ids=3,5,7 --restore-config=restore-config.json --config=/etc/wal-g/wal-g.yaml
```

#### Backup fetch mode
`--mode` allows to specify the desired mode of the backup-fetching.

- `default` will do the backup unpacking and prepare the configs [unpack+prepare]
- `unpack` will do backup unpacking only
- `prepare` will perform config preparation only.

```bash
wal-g backup-fetch LATEST --mode=unpack --restore-config=restore-config.json --config=/etc/wal-g/wal-g.yaml
```

#### Restore only specific databases
During partial restore wal-g restores only specified databases' files. Use 'database', 'database/namespace.table' or 'database/namespace/table' as a parameter ('public' namespace can be omitted).

Require files metadata with database names data, which is automatically collected during local backup. With remote backup this option does not work.   

Restores system databases, tables and aoseg tables automatically.

```bash
wal-g backup-fetch LATEST --restore-only=db, "db with spaces" --restore-config=restore-config.json --config=/etc/wal-g/wal-g.yaml
```

Note: Double quotes are only needed to insert spaces and will be ignored

Example:

`--restore-only=my_db,"another db"`

is equivalent to

`--restore-only=my_db,another" "db`

or even

`--restore-only=my_db,anoth"e"r" "d"b"`

Because of unrestored databases' remains are still in system tables, it is recommended to drop them.


#### In-place restore
WAL-G can also do in-place backup restoration without the restore config. It might be useful when restoring to the same hosts that were used to make a backup:
```bash
wal-g backup-fetch LATEST --in-place --config=/path/to/config.yaml
```

#### Delete concurrency
During the delete execution, WAL-G can process segments in parallel mode. To control, how many segments will be processed simultaneously, use the `WALG_GP_DELETE_CONCURRENCY` setting. The default value is `1`.

#### Temporary files for deletion
`WALG_DELETE_TEMP_FILE_LIMIT` sets the maximum combined size **in bytes** of temporary
deletion plans (`wal-g-delete-*`) and reference indexes (`wal-g-references-*`).
All segments in one WAL-G process share this limit, including during dry runs.
For example, `WALG_DELETE_TEMP_FILE_LIMIT=1073741824` allows 1 GiB.
Leave the setting unset or set it to `0` to disable the limit.

Allow space for both the inputs and the output of each sort or merge.
Prepared deletion plans remain on disk until the operation finishes.
If a write would exceed the limit, WAL-G stops planning before that write.
Lowering `WALG_GP_DELETE_CONCURRENCY` can reduce peak disk usage while sorting AO and PAX references.
On Unix, set `TMPDIR` to an existing writable directory to move these files.

#### AO/AOCS size threshold
To control the minimal size of the AO/AOCS segment file to be uploaded into the shared storage, use the `WALG_GP_AOSEG_SIZE_THRESHOLD`. The higher this value, the bigger the size of a single backup and the smaller the size of the shared AO/AOCS storage folder. Default value is `1048576 (1MB)`.

#### AO/AOCS deduplication age limit
To control the maximum possible time starting from the initial upload of the AO/AOCS segment files for their reuse in the following backups, use the `WALG_GP_AOSEG_DEDUPLICATION_AGE_LIMIT`. Smaller values will result in AO/AOCS files being reuploaded more frequently, leading to larger backups, and vice versa. Default value is `720h` (30 days).

#### PAX file size threshold (Cloudberry only)
PAX is a Cloudberry-only table access method whose data, external TOAST and visimap files live under `<relfilenode>_pax/` directories. WAL-G handles PAX similarly to AO/AOCS: files above a configurable size go to a dedicated `paxfiles/` storage prefix where they can be deduplicated across backups; smaller files are packed into the regular tar stream.

To control the minimal size of a PAX file (data, `.toast`, or `.visimap`) to be uploaded into the dedicated shared storage, use the `WALG_GP_PAXFILE_SIZE_THRESHOLD` setting. The higher this value, the bigger the size of a single backup and the smaller the size of the shared PAX storage folder. Default value is `1048576 (1MB)`.

#### PAX deduplication age limit (Cloudberry only)
To control the maximum possible time starting from the initial upload of a PAX file for its reuse in the following backups, use the `WALG_GP_PAXFILE_DEDUPLICATION_AGE_LIMIT`. When the limit elapses, the file is re-uploaded under a new storage key on the next backup; the previous object stays in `paxfiles/` until the backup that owns it is deleted. Smaller values therefore lead to more re-uploads and larger backups. Default value is `720h` (30 days).

### ``restore-point-list``

Lists currently available restore points in storage.

Usage:
```bash
wal-g restore-point-list [--pretty] [--json]
```

### Continuous recovery (ALPHA version)

NOTE: this feature is in ALPHA stage and is not recommended for production use.
Note: works only with Cloudberry Databases and Greenplum 6.25+.

Continuous recovery - is Disaster Recovery with 2 clusters. One cluster handles production workload. Second cluster is hot-standby. `wal-g follow-primary` command will apply WAL to all segments of the cluster guaranteeing that cluster state is consistent to some restore point. Users may stop original cluster and promote second cluster when needed (e.g. in case of disaster). All changes applied after last restore point will be lost.

Main difference between PiTR and `wal-g follow-primary` - continuous recovery will not promote cluster (as PiTR does) as a result - database will not start new timeline. And this will allow to apply new restore points.

`wal-g recovery-action` - is a command to control the `recovery_target_action` on all segments. Possible values are `promote`, `shutdown`, `pause` (check documentation for corresponding PostgreSQL version).

Usage:
```bash
# restore database from backup
wal-g backup-fetch LATEST --restore-config=${RESTORE_CONFIG}

# disallow automatic promotion:
wal-g recovery-action shutdown --restore-config=${RESTORE_CONFIG}

# start continuous recovery (repeat following commands in loop):
wal-g follow-primary RESTORE_POINT_NAME --restore-config=${RESTORE_CONFIG}
wait_postgres_shutdown

# promote cluster:
wal-g recovery-action promote --restore-config=${RESTORE_CONFIG}
```

*  `GPHOME`

To configure path to greenplum installation directory. Usually it is '/usr/local/greenplum-db-6' or '/opt/greenplum-db-6'


#### Check AO/AOCS tables 
WAL-G has special command to validate AO/AOCS tables length:
```bash
wal-g check-ao-aocs-length
```
It ensures that table files on disc are not shorter than expected EOF in metadata.
To check that last backup has EOF that is less or equal than current EOF, you can add flag: 
```bash
wal-g check-ao-aocs-length --check-backup
```
If you want to secect special backup for check, you can add it`s name:
```bash
wal-g check-ao-aocs-length --check-backup --backup-name=backup_name
```
### Restoring a Greenplum 6 cluster from pgBackRest

The GP binary can read a shared repository written by [Arenadata's
pgBackRest 2.54.2](https://github.com/arenadata/pgbackrest/tree/50901771c9fac025f53c271e4d44de6609963517).
This is a **component restore** for online format-5 full backups, not a way
to convert an arbitrary collection of segment backups into a consistent cluster.
Do not use the native WAL-G backup label, segment prefix, or `LATEST`.

1. On the producer, use one stanza per content (including the coordinator,
   normally `seg-1`). Use `fork=GPDB`, `compress-type=gz`, `repo1-block=n`;
   `repo1-bundle=y` is supported. Take a full backup on each primary, e.g.
   `PGOPTIONS='-c gp_session_role=utility' pgbackrest --stanza=seg0 --type=full backup`.
   Save the topology and, for each content, its stanza, exact full label and
   archive ID (`db-version`-`db-id` **of that backup**, e.g. `9.4-1`).
2. After **all** backups finish, create a unique distributed named restore
   point using `gp_create_restore_point()` on the coordinator (`gp_pitr` on
   GP6). Switch WAL on every primary and coordinator; retain and verify
   archive continuity from each backup through its restore-point record.
   For an existing backup obtain this metadata from the producer. Do not
   start if a component or a common recovery target is unaccounted for.
   See the [Greengage procedure](https://docs.arenadata.io/ru/blog/current/ADB/greengage-backup.html).
3. Use a separate, offline target with compatible binaries and the same
   content mapping. On each host run as the database OS user. Point WAL-G
   at the **repository root**, e.g. `{"WALG_FILE_PREFIX":"/mnt/pgbackrest"}`
   or `{"WALG_S3_PREFIX":"s3://bucket/repo"}`, using read-only access.
   The parent directory must exist and the target PGDATA must **not** exist.
   Example for one primary (substitute its actual metadata):

   ```sh
   wal-g --config /etc/wal-g/restore.json pgbackrest backup-fetch seg0 20250430-211837F /restore/seg0
   ```

4. In that component's GP6 `recovery.conf`, configure:

   ```ini
   restore_command = '/usr/bin/wal-g --config /etc/wal-g/restore.json pgbackrest wal-fetch seg0 9.4-1 "%f" "%p"'
   recovery_target_name = 'rp_1'
   ```

   Repeat for each primary and the coordinator, changing stanza/archive ID,
   **not** the target name. Isolate the target from clients, source hosts and
   writable source archives. Review restored config/paths, disable archiving
   to the original repository, sync restored files to disk, then start with
   the cluster tools. Verify each component reached the named point in its
   log and validate distributed data before admitting traffic. Rebuild mirrors
   separately. After a fetch error do not start or reuse its partial PGDATA.

The integration test uses Open-GPDB 6, local repository storage and no
mirrors. This recipe does not cover GP7, tablespaces, linked paths,
encrypted repositories, block-incremental, differential or incremental
backups. It is not a restore procedure for those layouts. A run on Open-GPDB
is not certification of a specific ADB Enterprise build: rehearse the
restore with the matching vendor binaries before relying on it.
