#!/bin/sh
set -e -x

. /usr/local/export_common.sh

export WALE_S3_PREFIX="s3://mysql-full-xtrabackup-no-binlog/$(hostname)-$(date +%s)-$$"

assert_binlog_disabled() {
    log_bin=$(mysql --batch --skip-column-names -e 'SELECT @@GLOBAL.log_bin')
    if [ "$log_bin" != 0 ]; then
        printf 'Expected log_bin=OFF, got %s\n' "$log_bin" >&2
        return 1
    fi
}

# MySQL 5.7 requires binary logging when GTID mode is enabled.
mysql_initialize_and_start --skip-log-bin --gtid-mode=OFF
assert_binlog_disabled

mysql sbtest <<'SQL'
CREATE TABLE backup_probe (id VARCHAR(32) PRIMARY KEY);
INSERT INTO backup_probe VALUES ('testpitr01'), ('testpitr02');
SQL

wal-g backup-push

mysql_kill_and_clean_data
wal-g backup-fetch LATEST
chown -R mysql:mysql "$MYSQLDATA"
mysql_start --skip-log-bin --gtid-mode=OFF
assert_binlog_disabled

restored=$(mysql --batch --skip-column-names sbtest -e 'SELECT id FROM backup_probe ORDER BY id')
expected=$(printf '%s\n' testpitr01 testpitr02)
if [ "$restored" != "$expected" ]; then
    printf 'Unexpected restored rows:\n%s\n' "$restored" >&2
    exit 1
fi
