# S3 Object Lock for Greenplum backups

Enable versioning and Object Lock on the bucket. Grant the uploader
`s3:PutObjectRetention` and grant segment uploaders `s3:GetObjectRetention`
to verify existing locks after a failed update. Set a 7-day base retention on
the coordinator and segments, including WAL archiving.

```yaml
S3_RETENTION_MODE: COMPLIANCE
S3_RETENTION_PERIOD: 604800  # seconds
```

The retention policy targets recovery to the backup's own distributed restore
point. Coordinator or segment failover during `backup-push` is unsupported.
Each instance must stay on its own timeline through creation of that restore
point, even after its local backup finishes. If failover occurs, take a new
backup once the cluster is stable. WAL-G does not detect every such switch.

| Object | Compliance retention |
| --- | --- |
| Heap data | `S3_RETENTION_PERIOD` |
| Sentinels and other backup metadata | `S3_RETENTION_PERIOD` |
| Segment manifests (`ao_files_metadata.json`, `pax_files_metadata.json`) | `S3_RETENTION_PERIOD` |
| WAL segments | `S3_RETENTION_PERIOD` |
| Timeline history files (`.history`) | `S3_RETENTION_PERIOD` at archive time only |
| Restore points | `S3_RETENTION_PERIOD` |
| Shared AO data in `aosegments/` | `S3_RETENTION_PERIOD` from upload or latest reuse, including use as a delta base |
| Shared PAX data in `paxfiles/` | `S3_RETENTION_PERIOD` from upload or the latest skipped upload |
| Cluster-level `ao_files_metadata.json` and `pax_files_metadata.json` (shared-size accounting) | `S3_RETENTION_PERIOD` |
| Cluster and segment WAL-size journals (`basebackups_005/journal_<backup>`) | No explicit WAL-G retention |

Each upload starts its own retention period. When a segment skips an unchanged
AO or PAX file, WAL-G renews the referenced object's lock using that storage's
`S3_RETENTION_PERIOD` and `S3_RETENTION_MODE` (COMPLIANCE or GOVERNANCE).
Without an explicit period, WAL-G sends no retention request on reuse.
If the update fails, the segment backup fails unless the existing lock already
covers the requested mode and deadline.

For AO, both skipping an unchanged file and appending a delta renew the full
file and every previous delta in its chain. If renewal fails before a new
delta upload, WAL-G falls back to uploading a complete file instead.

`WALG_GP_AOSEG_DEDUPLICATION_AGE_LIMIT` and `WALG_GP_PAXFILE_DEDUPLICATION_AGE_LIMIT`
still limit reuse based on the original upload time. A renewal leaves that time unchanged.

For size accounting and segment manifests, see [shared size objects](README.journal.md#shared-size).
