# WAL-G storage configuration

WAL-G can store backups in S3, Google Cloud Storage, Azure, Alicloud, Swift, remote host (via SSH) or local file system. 

Binaries include every storage by default. To build WAL-G with only some storages, see [Selecting storages](README.md#selecting-storages).

S3
-----------

To connect to Amazon S3, WAL-G requires that this variable be set:

* `WALG_S3_PREFIX`
(e.g. `s3://bucket/path/to/folder`) (alternative form `WALE_S3_PREFIX`)

WAL-G determines AWS credentials [like other AWS tools](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html). You can set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (optionally with `AWS_SESSION_TOKEN`), or `~/.aws/credentials` (optionally with `AWS_PROFILE`), or you can set nothing to fetch credentials from the EC2 metadata service automatically.

**Optional variables**

* `AWS_ROLE_ARN`
(e.g. `arn:aws:iam::123123123123:role/s3_access`)

Set this variable along with `AWS_ROLE_SESSION_NAME` if you are using [AWS IAM](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-role.html#cli-configure-role-oidc) roles to access S3 buckets.

* `AWS_ROLE_SESSION_NAME`

Specifies the name to attach to the role session. Useful only when `AWS_ROLE_ARN` is set.

* `AWS_CONFIG_FILE`

Path to the AWS shared config file, `~/.aws/config` by default. Can be set in individual storage configs, for example to use different `credential_process` settings in the `--from` and `--to` configs of `wal-g copy`. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, including values inherited from the main config or environment, take precedence over credentials from this file.

* `AWS_REGION`
(e.g. `us-west-2`)

WAL-G can automatically determine the S3 bucket's region using `s3:GetBucketLocation`, but if you wish to avoid this API call or forbid it from the applicable IAM policy, specify this variable.

* `AWS_ENDPOINT`

Overrides the default hostname to connect to an S3-compatible service. i.e, `http://s3-like-service:9000`

* `S3_ENDPOINT_SOURCE`

Use to bypass balancer and connect directly to host. In the balancer-bypass mode we replace the request host with the address of a specific node returned by the endpoint source.

Failover storages inherit this setting unless overridden. To use a different S3 service without discovery,
set `S3_ENDPOINT_SOURCE: ""` and its `AWS_ENDPOINT` explicitly in that storage's `WALG_FAILOVER_STORAGES` section.
Only secondary storages use an isolated discovery transport with keep-alives disabled.
Primary discovery behavior is unchanged, even when failover storages are configured or selected.

* `S3_ENDPOINT_PORT`

Sets port to use for s3 connection. By default 443 is used.

* `S3_ENDPOINT_PROTOCOL`

When `S3_ENDPOINT_SOURCE` is set, use this option to specify protocol (http, https). By default will use protocol from  `AWS_ENDPOINT`

* `AWS_S3_FORCE_PATH_STYLE`

To enable path-style addressing (i.e., `http://s3.amazonaws.com/BUCKET/KEY`) when connecting to an S3-compatible service that lack of support for sub-domain style bucket URLs (i.e., `http://BUCKET.s3.amazonaws.com/KEY`). Defaults to `false`.

* `AWS_REQUEST_CHECKSUM_CALCULATION`

Controls automatic S3 request checksum calculation, including multipart uploads, for all supported databases. Accepts `WHEN_SUPPORTED` (calculate when the operation supports checksums) or `WHEN_REQUIRED` (calculate only when required by the operation or when a checksum algorithm is explicitly selected), without regard to case. Available as an environment variable or config file setting, including in individual storage configs. An explicit storage config value takes precedence over the environment. If unset or empty, the AWS SDK uses the environment or the AWS profile's `request_checksum_calculation` setting, defaulting to `WHEN_SUPPORTED`.

* `AWS_RESPONSE_CHECKSUM_VALIDATION`

Controls S3 response checksum validation for all supported databases. Accepts `WHEN_SUPPORTED` (validate when the operation supports checksums) or `WHEN_REQUIRED` (validate when explicitly enabled for the operation), without regard to case. Available as an environment variable or config file setting, including in individual storage configs. An explicit storage config value takes precedence over the environment. If unset or empty, the AWS SDK uses the environment or the AWS profile's `response_checksum_validation` setting, defaulting to `WHEN_SUPPORTED`.

* `WALG_S3_STORAGE_CLASS`

To configure the S3 storage class used for backup files, use `WALG_S3_STORAGE_CLASS`. By default, WAL-G uses the "STANDARD" storage class. Other supported values include "STANDARD_IA" for Infrequent Access and "REDUCED_REDUNDANCY" for Reduced Redundancy.

* `WALG_S3_METADATA_STORAGE_CLASS`

Sets the S3 storage class for backup metadata uploads. If unset or empty, WAL-G
uses `WALG_S3_STORAGE_CLASS`.

* `WALG_S3_MAX_PART_SIZE`

Sets the S3 multipart upload part size in bytes. When it is not set and the input size is known, WAL-G selects at least 20 MiB and increases the part size when necessary to keep that object within S3's 10,000-part limit. Storage-to-storage copy passes the inventoried source-object size to the uploader, and seekable inputs are measured without reading them. Unknown-size inputs, such as newly compressed backup streams, remain direct streaming uploads with the 20 MiB default; WAL-G does not create temporary files. Set this option explicitly to use a fixed part size for every upload.

* `WALG_S3_SSE`

To enable S3 server-side encryption, set to the algorithm to use when storing the objects in S3 (i.e., `AES256`, `aws:kms`).

* `WALG_S3_SSE_KMS_ID`

If using S3 server-side encryption with `aws:kms`, the KMS Key ID to use for object encryption.

* `WALG_CSE_KMS_ID`

To configure AWS KMS key for client-side encryption and decryption. By default, no encryption is used. (AWS_REGION or WALG_CSE_KMS_REGION required to be set when using AWS KMS key client-side encryption)

* `WALG_CSE_KMS_REGION`

To configure AWS KMS key for client-side encryption and decryption. By default, no encryption is used. (AWS_REGION or WALG_CSE_KMS_REGION required to be set when using AWS KMS key client-side encryption)

* `WALG_S3_LOG_LEVEL`

Controls AWS SDK logging. Set to `RETRIES` to log request retries, or `DEVEL` to log HTTP requests, HTTP responses and retries. Unset by default; other values leave SDK debug logging disabled. Values are case-sensitive.

* `WALG_S3_RANGE_BATCH_ENABLED`

Set to TRUE to resume interrupted S3 downloads from the last byte read using HTTP Range requests. Disabled by default. Resumed requests retain SSE-C headers and the original object version or ETag when supplied by S3; inconsistent ranges or changed objects fail the read.

* `WALG_S3_RANGE_MAX_RETRIES`

When `WALG_S3_RANGE_BATCH_ENABLED` is enabled, limits additional connections over the entire lifetime of one object reader. Default is 10; zero disables reconnection. The budget is not reset after a successful read.

* `WALG_S3_MAX_RETRIES`

Limits additional attempts for each S3 request. Default is 15 (at most 16 total attempts); zero disables request retries. This WAL-G setting, including its default, takes precedence over AWS_MAX_ATTEMPTS and AWS profile retry settings. The SDK retry quota may stop retries before this limit.

* `WALG_S3_RESPONSE_HEADER_TIMEOUT`

Sets the timeout for waiting for response headers from S3 in seconds. Default is 0 (no timeout). Go starts this timer only after the entire request, including its body, has been written. It bounds waiting for response headers, not a stalled upload, response-body read, or the whole WAL-G operation across retries.

* `WALG_S3_MAX_IDLE_CONNS_PER_HOST`

Limits the number of idle keep-alive connections that WAL-G keeps for reuse for each S3 host (for each node address with `S3_ENDPOINT_SOURCE`). Default is 256; the value must be a positive integer. WAL-G does not open connections in advance: when more connections become idle than the limit allows, the extra connections are closed, and later requests open new TCP and TLS connections. Idle connections are closed after 90 seconds. Each storage, including each failover storage, has its own connection pool, and its total idle connection limit is raised to at least this value.

* `S3_MIN_THROTTLING_RETRY_DELAY`

Overrides the default minimum time between retries when throttled in milliseconds. Default is 500ms.

* `S3_MAX_THROTTLING_RETRY_DELAY`

Sets the maximum request retry delay in milliseconds. Default is 300000ms. The minimum throttling delay must be nonnegative and no greater than this positive maximum.

* `S3_ADDITIONAL_RETRYABLE_ERROR_CODES`

Comma-separated list of S3 error codes to retry in addition to the default ones, for example `InvalidRequest`. A response is retried if its error code is in the list, for any HTTP status. Codes are case-sensitive. The number of attempts is limited by `WALG_S3_MAX_RETRIES`. Empty by default.

A `MalformedXML` response to `CompleteMultipartUpload` is retried without any configuration, using the same upload ID and part ETags and the same attempt limit. If retries are exhausted, the upload is aborted as before.

Copy operations also use `WALG_DOWNLOAD_FILE_RETRIES` for whole-object retries (default 15 additional attempts; zero disables them). Database `copy`/`backup-copy` and `st copy` reopen the source and restart the destination upload after a transient source or destination failure, including a truncated source stream (`unexpected EOF`). The explicit source config value takes precedence over the main config or environment; destination config does not set this budget. Invalid or negative budgets are rejected.

These retry layers have separate budgets: SDK retries replay individual requests, optional range recovery resumes a download, and copy retries restart the entire object. Whole-object retries use exponential backoff starting at one second, with jitter and a 30-second cap. Cancellation interrupts backoff. Permanent errors stop immediately. Database copy publishes backup completion metadata only after payload transfers succeed, except for explicitly configured disaster-copy skips, which apply after retries are exhausted.

* `S3_RETENTION_PERIOD`

Sets retention period in seconds to files, uploaded to s3. Default is disabled with value -1.

* `S3_RETENTION_MODE`

Sets mode of retention (GOVERNANCE/COMPLIANCE). Default is GOVERNANCE, which means, that files can still be deleted if user has special permissions.
COMPLIANCE mode prohibits deletion for everyone before retention period is over.

* `S3_SKIP_VALIDATION`

By default wal-g validates s3 credentials before work. If you want to disable validation, set this setting to true.

* `S3_ENABLE_VERSIONING`

By default, WAL-G detects whether bucket versioning is enabled. Set `enabled` or
`disabled` to override detection; this does not change the bucket's S3 configuration.

With versioning enabled, `wal-g delete --confirm ...` permanently removes all
versions (including noncurrent versions) and delete markers of the objects selected
for deletion, rather than just adding delete markers. No S3 lifecycle rule is needed
to clean up those versions. Version-aware deletion is supported since v3.0.7.

Autodetection requires `s3:GetBucketVersioning`; listing and deleting versions require
`s3:ListBucketVersions` and `s3:DeleteObjectVersion`, in addition to the usual permissions.
If autodetection is not permitted, set `S3_ENABLE_VERSIONING=enabled` explicitly.
Setting `disabled` on a versioned bucket leaves noncurrent versions for lifecycle rules
or manual cleanup. S3 Object Lock retention still applies.

* `S3_DELETE_BATCH_SIZE`

Sets batch size for object deletion. By default is set to 1000.

PostgreSQL `delete garbage --confirm --skip-locked-wal` processes up to 500 payload objects at a time.
The flag is off by default. Without it, any per-object error fails the batch.
For each per-object `AccessDenied` on a WAL segment with an exact version ID,
WAL-G issues a [HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html)
request for that version. A future retention date or an active legal hold causes
a warning and leaves the version for a later cleanup. No preliminary HEAD scan
is performed. Missing lock information, a failed check, or any other unresolved
deletion error fails the command after processing the response.
Backup files, sentinels and delete markers remain subject to strict deletion.

Check access to version metadata and Object Lock fields
(`s3:GetObjectVersion`, `s3:GetObjectRetention`, `s3:GetObjectLegalHold`).
Active protection alone cannot establish whether the caller also lacks
[`s3:DeleteObjectVersion`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html).

GCS
-----------
To store backups in Google Cloud Storage, WAL-G requires that this variable be set:

* `WALG_GS_PREFIX`
to specify where to store backups (e.g. `gs://x4m-test-bucket/walg-folder`)

WAL-G determines Google Cloud credentials using [application-default credentials](https://cloud.google.com/docs/authentication/production) like other GCP tools. You can set `GOOGLE_APPLICATION_CREDENTIALS` to point to a service account json key from GCP. If you set nothing, WAL-G will attempt to fetch credentials from the GCE/GKE metadata service.

**Optional variables**

* `GCS_CONTEXT_TIMEOUT`

Default: 1 hour.

* `GCS_NORMALIZE_PREFIX`

Controls the trimming of extra slashes in paths. The default is `true`. To allow restoring from WAL-E archives on GCS, set it to `false` and keep double slashes in `WALG_GS_PREFIX` values.

* `GCS_ENCRYPTION_KEY`

To configure GCS Customer Supplied Encryption Key (CSEK) for client-side encryption and decryption. By default, Google-managed keys are used. CSEK must be a 32-byte AES-256 key, encoded in standard Base64.

* `GCS_MAX_CHUNK_SIZE`
(e.g. `16777216`)

Overrides the default `maximum chunk size` of 52428800 bytes (50 MiB). The size of the chunk must be specified in bytes. This parameter could be useful for different types of uploading (e.g. `16777216` (16MiB) would be perfect for `wal-push`, `52428800` (50MiB) is suitable for `backup-push`).

* `GCS_MAX_RETRIES`
(e.g. `1`)

Overrides the default upload and download retry limit while interacting with GCS.  Default: 16.

Azure
-----------
To store backups in Azure Storage, WAL-G requires that these variables be set:

* `WALG_AZ_PREFIX`
to specify where to store backups in Azure storage (e.g. `azure://test-container/walg-folder`)

* `AZURE_STORAGE_ACCOUNT`
to specify the storage account of your backups

WAL-G determines Azure Storage credentials using the [azure default credential chain](https://docs.microsoft.com/en-us/azure/developer/go/azure-sdk-authentication). You can set the standard `AZURE_CLIENT_ID`/`AZURE_TENANT_ID`/`AZURE_CLIENT_SECRET` environment variables to authenticate, or exclude them all if you are using a Managed Identity.

Alternatively, you can set `AZURE_STORAGE_ACCESS_KEY` to authenticate using the storage account's [access keys](https://docs.microsoft.com/en-us/azure/storage/common/storage-account-keys-manage), or set `AZURE_STORAGE_SAS_TOKEN` to make use of [SAS tokens](https://docs.microsoft.com/en-us/azure/storage/common/storage-sas-overview).

For deployments where Azure Storage is not under AzurePuplicCloud environment, WAL-G need to use different Azure Storage endpoint. You can use optional setting `AZURE_ENVIRONMENT_NAME` to select the correct Azure Environment, which will set the right Storage endpoint. Available setting values:  `"AzurePublicCloud"`, `"AzureUSGovernmentCloud"`, `"AzureChinaCloud"`, `"AzureGermanCloud"`. If setting is omitted or has a value different to the ones defined here, WAL-G will default to AzurePublicCloud.

WAL-G sets default upload buffer size to 64 Megabytes and uses 3 buffers by default. However, users can choose to override these values by setting optional environment variables.

* `WALG_AZURE_BUFFER_SIZE`
  (e.g. `33554432`)

Overrides the default `upload buffer size` of 8388608 bytes (8 MB). Note that the size of the buffer must be specified in bytes. Therefore, to use 32 MB sized buffers, this variable should be set to 33554432 bytes.

* `WALG_AZURE_MAX_BUFFERS`
  (e.g. `5`)

Overrides the default `maximum number of upload buffers`. By default, at most 4 buffers are used concurrently.

Alicloud OSS
-----------

To connect to Alicloud OSS, WAL-G requires that this variable be set:

* `WALG_OSS_PREFIX`
  (e.g. `oss://bucket/path/to/folder`)

You can set `OSS_ACCESS_KEY_ID` and `OSS_ACCESS_KEY_SECRET` (optionally with `OSS_SESSION_TOKEN`) to access the OSS.

* `OSS_REGION`

Set the region for the OSS bucket.

**Optional variables**

* `OSS_ROLE_ARN`

Set the RAM role ARN for the OSS bucket. This role must have permissions to access the bucket. RAM user should be allowed to assume this role. Set `OSS_ROLE_SESSION_NAME` to specify the session name for the role assumption.

* `OSS_SKIP_VALIDATION`

Whether to skip OSS client validation during initialization. Default is set to `false`, which means it will validate the client by making list request to OSS.

* `OSS_ENDPOINT`

Set the endpoint for the OSS bucket. For instance, if you want to connect to internal OSS endpoint, you may specify `https://oss-ap-southeast-5-internal.aliyuncs.com`.

* `OSS_UPLOAD_PART_SIZE`

Size of the part to upload when uploading large files to OSS. Alicloud OSS default is 6,291,456 bytes (6 MiB).

* `OSS_COPY_PART_SIZE`

Size of the part to copy when copying large files within OSS. Default OSS is 67,108,864 bytes (64 MiB).

Swift
-----------
To store backups in Swift object storage, WAL-G requires that this variable be set:

* `WALG_SWIFT_PREFIX`
to specify where to store backups in Swift object storage (e.g. `swift://test-container/walg-folder`)

WAL-G determines Swift object storage credentials using [openStack default credentials](https://www.swiftstack.com/docs/cookbooks/swift_usage/auth.html). You can use any of V1, V2, V3 of the SwiftStack Auth middleware to provide Swift object storage credentials.

File system
-----------
To store backups on files system, WAL-G requires that these variables be set:

* `WALG_FILE_PREFIX`
(e.g. `/tmp/wal-g-test-data`)

Please, keep in mind that by default storing backups on disk along with database is not safe. Do not use it as a disaster recovery plan.
If this is used with nfs networked storage, the backend should provide standard file system semantics (no async).

SSH
-----------
To store backups via ssh, WAL-G requires that these variables be set:
* `WALG_SSH_PREFIX` (e.g. `ssh://localhost/walg-folder`)
* `SSH_PORT` ssh connection port
* `SSH_USERNAME` connect with username
* `SSH_PASSWORD` connect with password
* `SSH_PRIVATE_KEY_PATH` or connect with a SSH KEY by specifying its full path

Examples
-----------
***Example: Using Minio.io S3-compatible storage***

```bash
AWS_ACCESS_KEY_ID: "<minio-key>"
AWS_SECRET_ACCESS_KEY: "<minio-secret>"
WALG_S3_PREFIX: "s3://my-minio-bucket/sub-dir"
AWS_ENDPOINT: "http://minio:9000"
AWS_S3_FORCE_PATH_STYLE: "true"
AWS_REGION: us-east-1
WALG_S3_CA_CERT_FILE: "/path/to/custom/ca/file"
```
