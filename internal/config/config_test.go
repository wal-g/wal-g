package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/config"
)

func TestGetMaxConcurrency_InvalidKey(t *testing.T) {
	_, err := config.GetMaxConcurrency("INVALID_KEY")

	assert.Error(t, err)
}

func TestGetMaxConcurrency_ValidKey(t *testing.T) {
	viper.Set(config.UploadConcurrencySetting, "100")
	actual, err := config.GetMaxConcurrency(config.UploadConcurrencySetting)

	assert.NoError(t, err)
	assert.Equal(t, 100, actual)
	resetToDefaults()
}

func TestGetMaxConcurrency_ValidKeyAndNegativeValue(t *testing.T) {
	viper.Set(config.UploadConcurrencySetting, "-5")
	_, err := config.GetMaxConcurrency(config.UploadConcurrencySetting)

	assert.Error(t, err)
	resetToDefaults()
}

func TestGetMaxConcurrency_ValidKeyAndInvalidValue(t *testing.T) {
	viper.Set(config.UploadConcurrencySetting, "invalid")
	_, err := config.GetMaxConcurrency(config.UploadConcurrencySetting)

	assert.Error(t, err)
	resetToDefaults()
}

func TestConfigureLogging_WhenLogLevelSettingIsNotSet(t *testing.T) {
	assert.NoError(t, config.ConfigureLogging())
}

func TestConfigureLogging_WhenLogLevelSettingIsSet(t *testing.T) {
	viper.Set(config.LogLevelSetting, "someOtherLevel")
	err := config.ConfigureLogging()

	assert.Error(t, err)
	assert.Error(t, tracelog.Setup(os.Stderr, viper.GetString(config.LogLevelSetting)))
	resetToDefaults()
}

func TestConfigureLogging_WhenLogDestinationSettingIsSet(t *testing.T) {
	viper.Set(config.LogLevelSetting, "/some/nonexistent/file")
	err := config.ConfigureLogging()

	assert.Error(t, err)
	resetToDefaults()
}

func TestInitConfigSetsConfigFilePath(t *testing.T) {
	beforeCfgFile := config.CfgFile
	t.Cleanup(func() {
		config.CfgFile = beforeCfgFile
		_ = os.Unsetenv(config.ConfigPathEnvVar)
	})

	config.CfgFile = ""
	assert.NoError(t, os.Setenv(config.ConfigPathEnvVar, "/tmp/from-env.json"))
	config.InitConfig()
	assert.Equal(t, "/tmp/from-env.json", config.CfgFile)

	config.CfgFile = "/tmp/from-flag.json"
	config.InitConfig()
	assert.Equal(t, "/tmp/from-flag.json", config.CfgFile)
}

func TestInitConfigDoesNotValidateDefaults(t *testing.T) {
	configFile, err := os.CreateTemp(t.TempDir(), "config-*.yaml")
	assert.NoError(t, err)
	assert.NoError(t, configFile.Close())

	logFile, err := os.CreateTemp(t.TempDir(), "warnings-*.log")
	assert.NoError(t, err)
	defer func() { _ = logFile.Close() }()

	oldCfgFile := config.CfgFile
	oldDefaults := config.DefaultConfigValues
	oldAllowedSettings := config.AllowedSettings
	t.Cleanup(func() {
		config.CfgFile = oldCfgFile
		config.DefaultConfigValues = oldDefaults
		config.AllowedSettings = oldAllowedSettings
		viper.Reset()
		tracelog.SetWarningOutput(os.Stderr)
	})

	viper.Reset()
	config.CfgFile = configFile.Name()
	config.DefaultConfigValues = map[string]string{
		config.FailoverStoragesCheckTimeout: "30s",
	}
	config.AllowedSettings = map[string]bool{}
	tracelog.SetWarningOutput(logFile)

	config.InitConfig()

	assert.NoError(t, logFile.Close())
	logOutput, err := os.ReadFile(logFile.Name())
	assert.NoError(t, err)
	assert.NotContains(t, strings.ToUpper(string(logOutput)), config.FailoverStoragesCheckTimeout+" IS UNKNOWN")
}

func TestCheckAllowedSettingsAcceptsCopyConcurrency(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "config.json")
	assert.NoError(t, os.WriteFile(configFile,
		[]byte(`{"WALG_COPY_CONCURRENCY": "4", "WALG_COPY_STAT_CONCURRENCY": "40", "WALG_NOT_A_SETTING": "1"}`), 0o600))

	logFile, err := os.CreateTemp(t.TempDir(), "warnings-*.log")
	assert.NoError(t, err)
	defer func() { _ = logFile.Close() }()

	oldAllowedSettings := config.AllowedSettings
	t.Cleanup(func() {
		config.AllowedSettings = oldAllowedSettings
		tracelog.SetWarningOutput(os.Stderr)
	})
	config.AllowedSettings = config.CommonAllowedSettings
	tracelog.SetWarningOutput(logFile)

	storageConfig := viper.New()
	config.ReadConfigFromFile(storageConfig, configFile)
	assert.Equal(t, "4", storageConfig.GetString(config.CopyConcurrency))
	config.CheckAllowedSettings(storageConfig)

	assert.NoError(t, logFile.Close())
	logOutput, err := os.ReadFile(logFile.Name())
	assert.NoError(t, err)
	assert.Contains(t, string(logOutput), "WALG_NOT_A_SETTING is unknown")
	assert.NotContains(t, string(logOutput), config.CopyConcurrency+" is unknown")
	assert.NotContains(t, string(logOutput), config.CopyStatConcurrency+" is unknown")
}

func TestInitConfigDoesNotPublishPgBackRestStanzaByDefault(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "config.json")
	assert.NoError(t, os.WriteFile(configFile, []byte(`{"PGHOST": "localhost"}`), 0o600))

	oldCfgFile := config.CfgFile
	oldDefaults := config.DefaultConfigValues
	oldAllowedSettings := config.AllowedSettings
	oldStanza, hadStanza := os.LookupEnv(config.PgBackRestStanza)
	oldPGHost, hadPGHost := os.LookupEnv(config.PgHostSetting)
	t.Cleanup(func() {
		config.CfgFile = oldCfgFile
		config.DefaultConfigValues = oldDefaults
		config.AllowedSettings = oldAllowedSettings
		viper.Reset()
		if hadStanza {
			_ = os.Setenv(config.PgBackRestStanza, oldStanza)
		} else {
			_ = os.Unsetenv(config.PgBackRestStanza)
		}
		if hadPGHost {
			_ = os.Setenv(config.PgHostSetting, oldPGHost)
		} else {
			_ = os.Unsetenv(config.PgHostSetting)
		}
	})

	_ = os.Unsetenv(config.PgBackRestStanza)
	_ = os.Unsetenv(config.PgHostSetting)
	viper.Reset()
	config.CfgFile = configFile
	config.DefaultConfigValues = nil
	config.AllowedSettings = nil
	internal.ConfigureSettings(config.PG)

	config.InitConfig()

	assert.False(t, viper.IsSet(config.PgBackRestStanza))
	_, envSet := os.LookupEnv(config.PgBackRestStanza)
	assert.False(t, envSet)
}

func resetToDefaults() {
	viper.Reset()
	internal.ConfigureSettings(config.PG)
	config.InitConfig()
	config.Configure()
}
