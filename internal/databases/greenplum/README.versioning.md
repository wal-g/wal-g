# S3 Object Lock for Greenplum backups

Enable versioning and Object Lock on the bucket. Grant the uploader
`s3:PutObjectRetention` and grant segment uploaders `s3:GetObjectRetention`
to verify existing locks after a failed update. Set a 7-day base retention on
the coordinator and segments, including WAL archiving.

```yaml
S3_RETENTION_MODE: COMPLIANCE
S3_RETENTION_PERIOD: 604800  # seconds
```

| Object | Compliance retention |
| --- | --- |
| Heap data | `S3_RETENTION_PERIOD` |
| Sentinels and other backup metadata | `S3_RETENTION_PERIOD` |
| Segment manifests (`ao_files_metadata.json`, `pax_files_metadata.json`) | `S3_RETENTION_PERIOD` |
| WAL segments | `S3_RETENTION_PERIOD` |
| Timeline history files (`.history`) | `S3_RETENTION_PERIOD` at archive time only (PITR is not guaranteed) |
| Restore points | `S3_RETENTION_PERIOD` |
| Shared AO data in `aosegments/` | `S3_RETENTION_PERIOD` from upload or latest reuse |
| Shared PAX data in `paxfiles/` | `S3_RETENTION_PERIOD` from upload or latest reuse |
| Cluster-level `ao_files_metadata.json` and `pax_files_metadata.json` (shared-size accounting) | `S3_RETENTION_PERIOD` |
| Cluster and segment WAL-size journals (`basebackups_005/journal_<backup>`) | No explicit WAL-G retention |

Each upload starts its own retention period. When a segment skips an unchanged
AO or PAX file, WAL-G renews the referenced object's lock using that storage's
`S3_RETENTION_PERIOD` and `S3_RETENTION_MODE` (COMPLIANCE or GOVERNANCE).
If the update fails, the segment backup fails unless the existing lock already
covers the requested mode and deadline.

For AO, both skipping an unchanged file and appending a delta renew the full
file and every previous delta in its chain. If renewal fails before a new
delta upload, WAL-G falls back to uploading a complete file instead.

For size accounting and segment manifests, see [shared size objects](README.journal.md#shared-size).
