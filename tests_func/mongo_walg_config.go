package functests

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/wal-g/wal-g/tests_func/helpers"
	"gopkg.in/yaml.v3"
)

func writeMongoWalgConfig(filename string, env map[string]string) error {
	admin := helpers.AdminCredsFromEnv(env)
	streamURI := url.URL{
		Scheme:   "mongodb",
		User:     url.UserPassword(admin.Username, admin.Password),
		Host:     net.JoinHostPort("127.0.0.1", strconv.Itoa(helpers.MongodPort)),
		Path:     "/",
		RawQuery: url.Values{"authSource": {admin.Database}}.Encode(),
	}
	// WAL-G passes the stream commands to a shell. Keep the whole URI as one
	// literal argument even when credentials contain shell metacharacters.
	streamArg := "--uri='" + strings.ReplaceAll(streamURI.String(), "'", "'\"'\"'") + "'"

	mongoURI := streamURI
	mongoURI.Path = "/" + admin.Database
	mongoURI.RawQuery = url.Values{
		"authSource":       {admin.Database},
		"keepAlive":        {"true"},
		"autoReconnect":    {"true"},
		"socketTimeoutMS":  {"3000"},
		"connectTimeoutMS": {"3000"},
		"readPreference":   {"primary"},
		"connect":          {"direct"},
	}.Encode()

	config := map[string]any{
		"AWS_ACCESS_KEY_ID":              env["S3_ACCESS_KEY"],
		"AWS_SECRET_ACCESS_KEY":          env["S3_SECRET_KEY"],
		"AWS_ENDPOINT":                   "http://" + net.JoinHostPort(env["S3_HOST"], env["S3_PORT"]),
		"AWS_S3_FORCE_PATH_STYLE":        "true",
		"MONGODB_URI":                    mongoURI.String(),
		"OPLOG_ARCHIVE_AFTER_SIZE":       "1048576",
		"OPLOG_ARCHIVE_TIMEOUT_INTERVAL": "5s",
		"OPLOG_PITR_DISCOVERY_INTERVAL":  "168h",
		"WALG_COMPRESSION_METHOD":        "brotli",
		"WALG_DISK_RATE_LIMIT":           "41943040",
		"WALG_NETWORK_RATE_LIMIT":        "10485760",
		"WALG_PGP_KEY_PATH":              "/etc/wal-g/gpg-key.armor",
		"WALG_S3_PREFIX":                 env["WALG_S3_PREFIX"],
		"WALG_SENTINEL_USER_DATA":        `{"key": "value"}`,
		"WALG_STREAM_CREATE_COMMAND":     "mongodump --archive " + streamArg,
		"WALG_STREAM_RESTORE_COMMAND":    "mongorestore --archive " + streamArg,
		"WALG_UPLOAD_CONCURRENCY":        1,
	}
	data, err := yaml.Marshal(config)
	if err != nil {
		return fmt.Errorf("encode MongoDB WAL-G test config: %w", err)
	}
	if err := os.WriteFile(filename, data, 0600); err != nil {
		return fmt.Errorf("write MongoDB WAL-G test config: %w", err)
	}
	return nil
}
