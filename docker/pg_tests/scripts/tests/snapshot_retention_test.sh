#!/bin/sh
# Run as an unprivileged user with PostgreSQL 10+ and wal-g on PATH.
set -eu
. "$(dirname "$0")/test_functions/pg_compat.sh"
work=$(mktemp -d)
export PGHOST="$work" PGUSER=postgres PGDATABASE=postgres
export WALG_FILE_PREFIX="$work/archive" WALG_DELTA_MAX_STEPS=0 WALG_DOWNLOAD_CONCURRENCY=1
data="$work/data"
cleanup() {
    if [ "$?" -ne 0 ] && [ -f "$work/postgres.log" ]; then tail -50 "$work/postgres.log" >&2; fi
    if [ -f "$data/postmaster.pid" ]; then pg_ctl -D "$data" -m immediate -w stop; fi
    rm -rf "$work"
}
trap cleanup EXIT
mkdir "$WALG_FILE_PREFIX"
sql() { psql -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
backup() {
    wal-g backup-push "$data" >&2
    wal-g backup-list | awk 'END {print $1}'
}
initdb -U postgres -D "$data" >/dev/null
cat >> "$data/postgresql.conf" <<CONF
listen_addresses = ''
unix_socket_directories = '$work'
archive_mode = on
archive_command = 'wal-g wal-push %p'
CONF
start() { pg_ctl -D "$data" -l "$work/postgres.log" -w start; }
start
sql 'CREATE TABLE snapshots (id integer); INSERT INTO snapshots VALUES (1)'
snapshot=$(backup)
wal-g backup-mark "$snapshot"
sql 'INSERT INTO snapshots VALUES (2)'
intervening=$(backup)
# Switch once before and once after a logged write to isolate a gap segment.
sql 'SELECT pg_switch_wal()'
sql 'INSERT INTO snapshots VALUES (3)'
gap=$(sql 'SELECT pg_walfile_name(pg_switch_wal())')
anchor=$(backup)
sql 'INSERT INTO snapshots VALUES (4)'
target=$(sql 'SELECT clock_timestamp()')
sql 'INSERT INTO snapshots VALUES (5)'
sql 'SELECT pg_switch_wal()'
pg_ctl -D "$data" -m fast -w stop

set -- "$WALG_FILE_PREFIX"/wal_005/"$gap".*
gap_file=$1
test -f "$gap_file"
wal-g delete before "$anchor"
wal-g backup-list > "$work/remaining"
grep -Fq "$intervening" "$work/remaining"
test -f "$gap_file"
wal-g delete before "$anchor" --confirm
wal-g backup-list > "$work/remaining"
if grep -Fq "$intervening" "$work/remaining"; then exit 1; fi
test ! -e "$gap_file"

restore() {
    rm -rf "$data"
    wal-g backup-fetch "$data" "$1"
    echo "archive_mode = off" >> "$data/postgresql.conf"
    write_recovery_settings "$data" <<CONF
restore_command = 'wal-g wal-fetch %f %p'
$2
recovery_target_action = 'promote'
CONF
    start
    for _ in $(seq 1 60); do
        [ "$(sql 'SELECT pg_is_in_recovery()')" = f ] && break
        sleep 1
    done
    test "$(sql 'SELECT pg_is_in_recovery()')" = f
    test "$(sql "SELECT string_agg(id::text, ':' ORDER BY id) FROM snapshots")" = "$3"
    pg_ctl -D "$data" -m fast -w stop
}
restore "$snapshot" "recovery_target = 'immediate'" 1
restore "$anchor" "recovery_target_time = '$target'" 1:2:3:4
