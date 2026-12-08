# S3 Object Lock for Greenplum backups

Enable versioning and Object Lock on the bucket. Configure the coordinator,
segments, and WAL archivists to use the same destination and base retention.
The following settings give a backup seven days of compliance retention.

```yaml
S3_RETENTION_MODE: COMPLIANCE
S3_RETENTION_PERIOD: 604800  # seconds
```

WAL-G uploads heap data, AO and PAX objects, and archived WAL with the base
retention period. The AO and PAX deduplication age limits control how long
a shared file may be reused after its initial upload.

In compliance mode, WAL-G protects the objects needed to restore a backup
until `S3_RETENTION_PERIOD` seconds after the backup finishes. The coordinator
protects the following objects before publishing the cluster stop sentinel.

* Segment backup payloads, sentinels, and manifests for the current backup
  and its incremental ancestors.
* All AO/PAX files listed in those manifests, including reused files.
* The WAL required by each segment and the coordinator to reach the cluster
  restore point, including timeline history on the recovery path.

The coordinator writes the restore point JSON and then the cluster stop
sentinel with the same retention deadline.

The coordinator needs `s3:GetObjectRetention` and `s3:PutObjectRetention` as
well as read access to the segment archives. It uses HEAD on individual keys
and extends locks by version ID. Reusing an object in another backup can
extend its deadline. Existing longer compliance locks keep their deadlines,
including locks created by older WAL-G versions. During a rolling upgrade,
upgrade the coordinator first so it can extend locks for new segment uploads.

The coordinator waits up to five minutes for each segment's restore-point WAL
to appear in the archive. The restore point must identify each segment's WAL
timeline. Recovery across timelines also requires access to the archived
timeline history in decrypted form. A missing dependency or failed retention update
aborts publication. Locks already extended during a failed attempt expire at
their assigned deadlines. Bucket policies and legal holds still apply.

WAL-size journals are written without explicit WAL-G retention. For size
accounting and segment manifests see [shared size objects](README.journal.md#shared-size).
