package pg

import (
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	conf "github.com/wal-g/wal-g/internal/config"
)

func TestResolvePgBackRestStanza(t *testing.T) {
	t.Cleanup(viper.Reset)

	viper.Reset()
	assert.Equal(t, defaultPgBackRestStanza, resolvePgBackRestStanza())

	viper.Set(conf.PgBackRestStanza, "")
	assert.Equal(t, defaultPgBackRestStanza, resolvePgBackRestStanza())

	viper.Set(conf.PgBackRestStanza, "custom-stanza")
	assert.Equal(t, "custom-stanza", resolvePgBackRestStanza())
}
