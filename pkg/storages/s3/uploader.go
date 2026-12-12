package s3

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/pkg/errors"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

type UploaderConfig struct {
	UploadConcurrency            int
	MaxPartSize                  int
	AutoPartSize                 bool
	StorageClass                 string
	MetadataStorageClass         string
	ServerSideEncryption         string
	ServerSideEncryptionCustomer string
	ServerSideEncryptionKMSID    string
	RetentionPeriod              int
	RetentionMode                string
}

//go:generate mockgen -destination=../../../test/mocks/mock_s3_uploader_api.go -package mocks -build_flags -mod=readonly github.com/wal-g/wal-g/pkg/storages/s3 UploaderAPI

// UploaderAPI is the narrow caller-defined interface against v2's manager.Uploader.
// v2 has no s3manageriface package.
type UploaderAPI interface {
	Upload(ctx context.Context, input *s3.PutObjectInput, opts ...func(*manager.Uploader)) (*manager.UploadOutput, error)
}

func createUploader(s3Client *s3.Client, config *UploaderConfig) (*Uploader, error) {
	uploaderAPI := CreateUploaderAPI(s3Client, config.MaxPartSize, config.UploadConcurrency)

	if (config.ServerSideEncryption == "aws:kms") == (config.ServerSideEncryptionKMSID == "") {
		return nil, fmt.Errorf("server-side encryption KMS key ID must be set if 'aws:kms' encryption is used")
	}
	uploader := NewUploader(
		uploaderAPI,
		config.ServerSideEncryption,
		config.ServerSideEncryptionCustomer,
		config.ServerSideEncryptionKMSID,
		config.StorageClass,
		config.RetentionMode,
		config.RetentionPeriod,
	)
	uploader.partSize = int64(config.MaxPartSize)
	uploader.autoPartSize = config.AutoPartSize
	uploader.metadataStorageClass = config.MetadataStorageClass
	return uploader, nil
}

type Uploader struct {
	uploaderAPI          UploaderAPI
	partSize             int64
	autoPartSize         bool
	serverSideEncryption string
	SSECustomerKey       string
	SSEKMSKeyID          string
	StorageClass         string
	metadataStorageClass string
	RetentionMode        string
	RetentionPeriod      time.Duration
}

func NewUploader(uploaderAPI UploaderAPI, serverSideEncryption, sseCustomerKey, sseKmsKeyID, storageClass,
	retentionMode string, retentionPeriod int) *Uploader {
	if retentionMode == "" {
		retentionMode = "GOVERNANCE"
	}
	return &Uploader{
		uploaderAPI:          uploaderAPI,
		serverSideEncryption: serverSideEncryption,
		SSECustomerKey:       sseCustomerKey,
		SSEKMSKeyID:          sseKmsKeyID,
		StorageClass:         storageClass,
		RetentionMode:        retentionMode,
		RetentionPeriod:      time.Duration(retentionPeriod),
	}
}

func (uploader *Uploader) objectLock(ctx context.Context) (types.ObjectLockMode, *time.Time) {
	if storage.SkipRetentionFromContext(ctx) || uploader.RetentionPeriod == defaultDisabledRetentionPeriod {
		return "", nil
	}
	until := time.Now().Add(time.Second * uploader.RetentionPeriod)
	if uploader.RetentionMode == string(types.ObjectLockModeCompliance) {
		if deadline := storage.RetentionDeadline(ctx); !deadline.IsZero() {
			return types.ObjectLockModeCompliance, &deadline
		}
		extra := storage.AdditionalRetentionFromContext(ctx)
		if extra > 0 {
			until = until.Add(extra)
		}
	}
	return types.ObjectLockMode(uploader.RetentionMode), &until
}

func (uploader *Uploader) createUploadInput(ctx context.Context, bucket, path string, content io.Reader) *s3.PutObjectInput {
	defaultClass := uploader.StorageClass
	if storage.MetadataStorageClassRequested(ctx) {
		defaultClass = cmp.Or(uploader.metadataStorageClass, defaultClass)
	}
	uploadInput := &s3.PutObjectInput{
		Bucket:       aws.String(bucket),
		Key:          aws.String(path),
		Body:         content,
		StorageClass: types.StorageClass(cmp.Or(storage.StorageClassFromContext(ctx), defaultClass)),
	}
	uploadInput.ObjectLockMode, uploadInput.ObjectLockRetainUntilDate = uploader.objectLock(ctx)

	if uploader.serverSideEncryption != "" {
		if uploader.SSECustomerKey != "" {
			uploadInput.SSECustomerAlgorithm = aws.String(uploader.serverSideEncryption)
			uploadInput.SSECustomerKey = aws.String(sseCustomerKeyB64(uploader.SSECustomerKey))
			customerKeyMD5 := GetSSECustomerKeyMD5(uploader.SSECustomerKey)
			uploadInput.SSECustomerKeyMD5 = aws.String(customerKeyMD5)
		} else {
			uploadInput.ServerSideEncryption = types.ServerSideEncryption(uploader.serverSideEncryption)
		}

		if uploader.SSEKMSKeyID != "" {
			// Only aws:kms implies sseKmsKeyId, checked during validation
			uploadInput.SSEKMSKeyId = aws.String(uploader.SSEKMSKeyID)
		}
	}

	return uploadInput
}

func (uploader *Uploader) upload(ctx context.Context, bucket, path string, content io.Reader) error {
	input := uploader.createUploadInput(ctx, bucket, path, content)
	if !uploader.autoPartSize {
		_, err := uploader.uploaderAPI.Upload(ctx, input)
		return errors.Wrapf(err, "failed to upload '%s' to bucket '%s'", path, bucket)
	}

	size, known := uploadSize(content)
	if !known {
		_, err := uploader.uploaderAPI.Upload(ctx, input)
		return errors.Wrapf(err, "failed to upload '%s' to bucket '%s'", path, bucket)
	}

	partSize := max((size+int64(manager.MaxUploadParts)-1)/int64(manager.MaxUploadParts), uploader.partSize)
	_, err := uploader.uploaderAPI.Upload(ctx, input, func(options *manager.Uploader) {
		options.PartSize = partSize
	})
	return errors.Wrapf(err, "failed to upload '%s' to bucket '%s'", path, bucket)
}

// uploadSize obtains the remaining content size without reading or buffering
// it. Storage-to-storage copies provide SizedReader;
func uploadSize(content io.Reader) (int64, bool) {
	if sized, ok := content.(storage.SizedReader); ok {
		size := sized.RemainingSize()
		return size, size >= 0
	}
	return 0, false
}

// CreateUploaderAPI returns an uploader with customizable concurrency
// and part size. v2's manager.NewUploader requires the concrete S3 client (not
// our narrow API), since multipart upload uses methods beyond folder.go's set.
func CreateUploaderAPI(svc *s3.Client, partsize, concurrency int) UploaderAPI {
	return manager.NewUploader(svc, func(u *manager.Uploader) {
		u.PartSize = int64(partsize)
		u.Concurrency = concurrency
		u.RequestChecksumCalculation = svc.Options().RequestChecksumCalculation
	})
}

func partitionObjects(objects []storage.Object, blockSize int) [][]storage.Object {
	if blockSize <= 0 {
		return [][]storage.Object{objects}
	}
	partition := make([][]storage.Object, 0)
	for i := 0; i < len(objects); i += blockSize {
		if i+blockSize > len(objects) {
			partition = append(partition, objects[i:])
		} else {
			partition = append(partition, objects[i:i+blockSize])
		}
	}
	return partition
}
