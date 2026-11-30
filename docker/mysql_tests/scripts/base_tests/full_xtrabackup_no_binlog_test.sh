#!/bin/sh
set -e -x

. /usr/local/export_common.sh

# Use a fresh prefix so a previous run cannot satisfy backup-fetch LATEST.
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
CREATE TABLE backup_probe (id INT PRIMARY KEY, value VARCHAR(16) NOT NULL);
INSERT INTO backup_probe VALUES (1, 'alpha'), (2, 'beta');
SQL

wal-g backup-push

mysql_kill_and_clean_data
wal-g backup-fetch LATEST
chown -R mysql:mysql "$MYSQLDATA"
mysql_start --skip-log-bin --gtid-mode=OFF
assert_binlog_disabled

restored=$(mysql --batch --skip-column-names sbtest -e 'SELECT id, value FROM backup_probe ORDER BY id')
expected=$(printf '1\talpha\n2\tbeta\n')
if [ "$restored" != "$expected" ]; then
    printf 'Unexpected restored rows:\n%s\n' "$restored" >&2
    exit 1
fi
