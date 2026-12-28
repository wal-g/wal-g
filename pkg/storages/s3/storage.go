package s3

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

var _ storage.HashableStorage = &Storage{}

type Storage struct {
	rootFolder storage.Folder
	hash       string
}

type Config struct {
	IsolateEndpointSource      bool     `json:"-"`
	Secrets                    *Secrets `json:"-"`
	MaxIdleConnsPerHost        int      `json:"-"`
	Region                     string
	Endpoint                   string
	EndpointSource             string
	EndpointPort               string
	EndpointProtocol           string
	Bucket                     string
	RootPath                   string
	AccessKey                  string
	SessionToken               string
	SharedConfigFile           string
	RoleARN                    string
	DualStack                  bool
	SessionName                string
	CACertFile                 string
	SkipValidation             bool
	UseYCSessionToken          string
	ForcePathStyle             bool
	RequestChecksumCalculation string
	ResponseChecksumValidation string
	RequestAdditionalHeaders   string
	MaxRetries                 int
	RetryableErrorCodes        map[string]struct{}
	RequestTimeout             time.Duration
	LogLevel                   string
	Uploader                   *UploaderConfig
	RangeBatchEnabled          bool
	RangeMaxRetries            int
	MinThrottlingRetryDelay    time.Duration
	MaxThrottlingRetryDelay    time.Duration
	Disable100Continue         bool
	DisableConditionalPut      bool
	EnableVersioning           string
	DeleteBatchSize            int
	showAllVersions            bool // When true, include deleted objects in listing (for st ls --all-versions)
	listingMu                  sync.Mutex
}

type Secrets struct {
	SecretKey string
}

// TODO: Unit tests
func NewStorage(ctx context.Context, config *Config, rootWraps ...storage.WrapRootFolder) (*Storage, error) {
	awsCfg, s3Opts, err := loadAWSConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create new AWS config: %w", err)
	}

	s3Client := s3.NewFromConfig(awsCfg, s3Opts...)

	uploader, err := createUploader(s3Client, config.Uploader)
	if err != nil {
		return nil, fmt.Errorf("create new S3 uploader: %w", err)
	}

	var folder storage.Folder = NewFolder(s3Client, uploader, config.RootPath, config)

	for _, wrap := range rootWraps {
		folder = wrap(folder)
	}

	if !config.SkipValidation {
		err = folder.Validate(ctx)
		if err != nil {
			return nil, err
		}
	}

	hash, err := storage.ComputeConfigHash("s3", config)
	if err != nil {
		return nil, fmt.Errorf("compute config hash: %w", err)
	}

	return &Storage{folder, hash}, nil
}

func (s *Storage) RootFolder() storage.Folder {
	return s.rootFolder
}

func (s *Storage) ConfigHash() string {
	return s.hash
}

func (s *Storage) Close() error {
	// Nothing to close: the v2 S3 client doesn't require explicit shutdown
	return nil
}
