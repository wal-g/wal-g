package s3

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/pkg/storages/storage/setting"
)

// TODO: Merge the settings and their default values with ones defined in internal/config.go

const (
	endpointSetting                   = "AWS_ENDPOINT"
	regionSetting                     = "AWS_REGION"
	forcePathStyleSetting             = "AWS_S3_FORCE_PATH_STYLE"
	requestChecksumCalculationSetting = "AWS_REQUEST_CHECKSUM_CALCULATION"
	responseChecksumValidationSetting = "AWS_RESPONSE_CHECKSUM_VALIDATION"
	accessKeyIDSetting                = "AWS_ACCESS_KEY_ID"
	accessKeySetting                  = "AWS_ACCESS_KEY"
	secretAccessKeySetting            = "AWS_SECRET_ACCESS_KEY"
	secretKeySetting                  = "AWS_SECRET_KEY"
	sessionTokenSetting               = "AWS_SESSION_TOKEN"
	sharedConfigFileSetting           = "AWS_CONFIG_FILE"
	sessionNameSetting                = "AWS_ROLE_SESSION_NAME"
	roleARNSetting                    = "AWS_ROLE_ARN"
	dualStackSetting                  = "AWS_DUAL_STACK"
	skipValidationSetting             = "S3_SKIP_VALIDATION"
	useYcSessionTokenSetting          = "S3_USE_YC_SESSION_TOKEN"
	sseSetting                        = "S3_SSE"
	sseCSetting                       = "S3_SSE_C"
	sseKmsIDSetting                   = "S3_SSE_KMS_ID"
	storageClassSetting               = "S3_STORAGE_CLASS"
	metadataStorageClassSetting       = "S3_METADATA_STORAGE_CLASS"
	uploadConcurrencySetting          = "UPLOAD_CONCURRENCY"
	caCertFileSetting                 = "S3_CA_CERT_FILE"
	maxPartSizeSetting                = "S3_MAX_PART_SIZE"
	endpointSourceSetting             = "S3_ENDPOINT_SOURCE"
	endpointPortSetting               = "S3_ENDPOINT_PORT"
	endpointProtocolSetting           = "S3_ENDPOINT_PROTOCOL"
	logLevelSetting                   = "S3_LOG_LEVEL"
	rangeBatchEnabledSetting          = "S3_RANGE_BATCH_ENABLED"
	rangeQueriesMaxRetriesSetting     = "S3_RANGE_MAX_RETRIES"
	requestAdditionalHeadersSetting   = "S3_REQUEST_ADDITIONAL_HEADERS"
	retentionPeriodSetting            = "S3_RETENTION_PERIOD"
	retentionModeSetting              = "S3_RETENTION_MODE"
	// limiters for retry policy during interaction with S3
	maxRetriesSetting              = "S3_MAX_RETRIES"
	requestTimeoutSetting          = "S3_RESPONSE_HEADER_TIMEOUT"
	minThrottlingRetryDelaySetting = "S3_MIN_THROTTLING_RETRY_DELAY"
	maxThrottlingRetryDelaySetting = "S3_MAX_THROTTLING_RETRY_DELAY"
	retryableErrorCodesSetting     = "S3_ADDITIONAL_RETRYABLE_ERROR_CODES"
	disable100ContinueSetting      = "S3_DISABLE_100_CONTINUE"
	disableConditionalPutSetting   = "S3_DISABLE_CONDITIONAL_PUT"
	enableVersioningSetting        = "S3_ENABLE_VERSIONING"
	deleteBatchSizeSetting         = "S3_DELETE_BATCH_SIZE"
	maxIdleConnsPerHostSetting     = "S3_MAX_IDLE_CONNS_PER_HOST"
)

var SettingList = []string{
	endpointPortSetting,
	endpointSetting,
	endpointSourceSetting,
	endpointProtocolSetting,
	regionSetting,
	forcePathStyleSetting,
	requestChecksumCalculationSetting,
	responseChecksumValidationSetting,
	accessKeyIDSetting,
	accessKeySetting,
	secretAccessKeySetting,
	secretKeySetting,
	sessionTokenSetting,
	sharedConfigFileSetting,
	sessionNameSetting,
	roleARNSetting,
	dualStackSetting,
	skipValidationSetting,
	useYcSessionTokenSetting,
	sseSetting,
	sseCSetting,
	sseKmsIDSetting,
	storageClassSetting,
	metadataStorageClassSetting,
	uploadConcurrencySetting,
	caCertFileSetting,
	maxPartSizeSetting,
	logLevelSetting,
	rangeBatchEnabledSetting,
	rangeQueriesMaxRetriesSetting,
	maxRetriesSetting,
	requestTimeoutSetting,
	requestAdditionalHeadersSetting,
	minThrottlingRetryDelaySetting,
	maxThrottlingRetryDelaySetting,
	retryableErrorCodesSetting,
	retentionPeriodSetting,
	retentionModeSetting,
	disable100ContinueSetting,
	disableConditionalPutSetting,
	enableVersioningSetting,
	deleteBatchSizeSetting,
	maxIdleConnsPerHostSetting,
}

const (
	defaultPort                    = "443"
	defaultDualStack               = false
	defaultSkipValidation          = true
	defaultForcePathStyle          = false
	defaultMaxRetries              = 15
	defaultRequestTimeout          = 0
	defaultMinThrottlingRetryDelay = 500
	defaultMaxThrottlingRetryDelay = 300000
	defaultMaxPartSize             = 20 << 20
	defaultStorageClass            = "STANDARD"
	defaultRangeBatchEnabled       = false
	defaultRangeMaxRetries         = 10
	defaultDisabledRetentionPeriod = -1
	defaultDisable100Continue      = false
	defaultDisableConditionalPut   = false
	defaultDeleteBatchSize         = 1000
	defaultMaxIdleConnsPerHost     = 256
)

func ConfigureStorage(
	ctx context.Context, prefix string, settings map[string]string, rootWraps ...storage.WrapRootFolder,
) (storage.HashableStorage, error) {
	return configureStorage(ctx, prefix, settings, false, rootWraps...)
}

// ConfigureStorageWithFailover configures a secondary storage without changing primary discovery.
func ConfigureStorageWithFailover(
	ctx context.Context, prefix string, settings map[string]string, rootWraps ...storage.WrapRootFolder,
) (storage.HashableStorage, error) {
	return configureStorage(ctx, prefix, settings, true, rootWraps...)
}

//nolint:funlen,gocyclo
func configureStorage(
	ctx context.Context,
	prefix string,
	settings map[string]string,
	isolateEndpointSource bool,
	rootWraps ...storage.WrapRootFolder,
) (storage.HashableStorage, error) {
	bucket, rootPath, err := storage.GetPathFromPrefix(prefix)
	if err != nil {
		return nil, fmt.Errorf("extract bucket and path from prefix %q: %w", prefix, err)
	}

	port := defaultPort
	if p, ok := settings[endpointPortSetting]; ok {
		port = p
	}
	dualStack, err := setting.BoolOptional(settings, dualStackSetting, defaultDualStack)
	if err != nil {
		return nil, err
	}
	skipValidation, err := setting.BoolOptional(settings, skipValidationSetting, defaultSkipValidation)
	if err != nil {
		return nil, err
	}
	forcePathStyle, err := setting.BoolOptional(settings, forcePathStyleSetting, defaultForcePathStyle)
	if err != nil {
		return nil, err
	}
	maxRetries, err := setting.IntOptional(settings, maxRetriesSetting, defaultMaxRetries)
	if err != nil {
		return nil, err
	}
	if maxRetries < 0 || maxRetries == int(^uint(0)>>1) {
		return nil, fmt.Errorf("%s must be nonnegative and leave room for the initial attempt", maxRetriesSetting)
	}
	requestTimeout, err := setting.IntOptional(settings, requestTimeoutSetting, defaultRequestTimeout)
	if err != nil {
		return nil, err
	}
	minThrottlingRetryDelay, err := setting.IntOptional(settings, minThrottlingRetryDelaySetting, defaultMinThrottlingRetryDelay)
	if err != nil {
		return nil, err
	}
	maxThrottlingRetryDelay, err := setting.IntOptional(settings, maxThrottlingRetryDelaySetting, defaultMaxThrottlingRetryDelay)
	if err != nil {
		return nil, err
	}
	if minThrottlingRetryDelay < 0 || maxThrottlingRetryDelay <= 0 || minThrottlingRetryDelay > maxThrottlingRetryDelay ||
		int64(maxThrottlingRetryDelay) > int64((1<<63-1)/time.Millisecond) {
		return nil, fmt.Errorf("S3 retry delays must satisfy 0 <= minimum <= maximum, with a positive representable maximum")
	}
	uploadConcurrency, err := setting.Int(settings, uploadConcurrencySetting)
	if err != nil {
		return nil, err
	}
	maxPartSize, err := setting.IntOptional(settings, maxPartSizeSetting, defaultMaxPartSize)
	if err != nil {
		return nil, err
	}
	_, explicitlyConfiguredPartSize := settings[maxPartSizeSetting]
	autoPartSize := !explicitlyConfiguredPartSize
	storageClass := defaultStorageClass
	if class, ok := settings[storageClassSetting]; ok {
		storageClass = class
	}
	rangeBatchEnabled, err := setting.BoolOptional(settings, rangeBatchEnabledSetting, defaultRangeBatchEnabled)
	if err != nil {
		return nil, err
	}
	rangeMaxRetries, err := setting.IntOptional(settings, rangeQueriesMaxRetriesSetting, defaultRangeMaxRetries)
	if err != nil {
		return nil, err
	}
	if rangeMaxRetries < 0 {
		return nil, fmt.Errorf("%s must be nonnegative", rangeQueriesMaxRetriesSetting)
	}
	retentionPeriod, err := setting.IntOptional(settings, retentionPeriodSetting, defaultDisabledRetentionPeriod)
	if err != nil {
		return nil, err
	}
	disable100Continue, err := setting.BoolOptional(settings, disable100ContinueSetting, defaultDisable100Continue)
	if err != nil {
		return nil, err
	}
	disableConditionalPut, err := setting.BoolOptional(settings, disableConditionalPutSetting, defaultDisableConditionalPut)
	if err != nil {
		return nil, err
	}

	deleteBatchSize, err := setting.IntOptional(settings, deleteBatchSizeSetting, defaultDeleteBatchSize)
	if err != nil {
		return nil, err
	}

	maxIdleConnsPerHost, err := setting.IntOptional(settings, maxIdleConnsPerHostSetting, defaultMaxIdleConnsPerHost)
	if err != nil {
		return nil, err
	}
	if maxIdleConnsPerHost <= 0 {
		return nil, fmt.Errorf("%s must be positive", maxIdleConnsPerHostSetting)
	}

	config := &Config{
		Secrets: &Secrets{
			SecretKey: strings.TrimSpace(setting.FirstDefined(settings, secretAccessKeySetting, secretKeySetting)),
		},
		Region:                     settings[regionSetting],
		Endpoint:                   settings[endpointSetting],
		EndpointSource:             settings[endpointSourceSetting],
		IsolateEndpointSource:      isolateEndpointSource,
		EndpointPort:               port,
		EndpointProtocol:           settings[endpointProtocolSetting],
		Bucket:                     bucket,
		RootPath:                   rootPath,
		AccessKey:                  strings.TrimSpace(setting.FirstDefined(settings, accessKeyIDSetting, accessKeySetting)),
		SessionToken:               settings[sessionTokenSetting],
		SharedConfigFile:           settings[sharedConfigFileSetting],
		RoleARN:                    settings[roleARNSetting],
		DualStack:                  dualStack,
		SessionName:                settings[sessionNameSetting],
		CACertFile:                 settings[caCertFileSetting],
		SkipValidation:             skipValidation,
		UseYCSessionToken:          settings[useYcSessionTokenSetting],
		ForcePathStyle:             forcePathStyle,
		RequestChecksumCalculation: settings[requestChecksumCalculationSetting],
		ResponseChecksumValidation: settings[responseChecksumValidationSetting],
		RequestAdditionalHeaders:   settings[requestAdditionalHeadersSetting],
		MaxRetries:                 maxRetries,
		RetryableErrorCodes:        parseErrorCodes(settings[retryableErrorCodesSetting]),
		RequestTimeout:             time.Duration(requestTimeout) * time.Second,
		LogLevel:                   settings[logLevelSetting],
		Uploader: &UploaderConfig{
			UploadConcurrency:            uploadConcurrency,
			MaxPartSize:                  maxPartSize,
			AutoPartSize:                 autoPartSize,
			StorageClass:                 storageClass,
			MetadataStorageClass:         settings[metadataStorageClassSetting],
			ServerSideEncryption:         settings[sseSetting],
			ServerSideEncryptionCustomer: settings[sseCSetting],
			ServerSideEncryptionKMSID:    settings[sseKmsIDSetting],
			RetentionPeriod:              retentionPeriod,
			RetentionMode:                settings[retentionModeSetting],
		},
		RangeBatchEnabled:       rangeBatchEnabled,
		RangeMaxRetries:         rangeMaxRetries,
		MinThrottlingRetryDelay: time.Duration(minThrottlingRetryDelay) * time.Millisecond,
		MaxThrottlingRetryDelay: time.Duration(maxThrottlingRetryDelay) * time.Millisecond,
		Disable100Continue:      disable100Continue,
		DisableConditionalPut:   disableConditionalPut,
		EnableVersioning:        settings[enableVersioningSetting],
		DeleteBatchSize:         deleteBatchSize,
		MaxIdleConnsPerHost:     maxIdleConnsPerHost,
	}

	st, err := NewStorage(ctx, config, rootWraps...)
	if err != nil {
		return nil, fmt.Errorf("create S3 storage: %w", err)
	}
	return st, nil
}

func parseErrorCodes(value string) map[string]struct{} {
	codes := make(map[string]struct{})
	for _, code := range strings.Split(value, ",") {
		code = strings.TrimSpace(code)
		if code != "" {
			codes[code] = struct{}{}
		}
	}
	return codes
}
