#!/bin/sh
set -eu

# Do not inherit a developer's storage destinations or PostgreSQL settings.
if [ "${1:-}" != "--isolated" ]; then
    exec env -i PATH="$PATH" LC_ALL=C /bin/sh "$0" --isolated
fi

. "$(dirname "$0")/test_functions/pg_compat.sh"

# Use a private socket and filesystem archive so this also runs outside Docker.
work=$(mktemp -d /tmp/walg-policy.XXXXXXXX)
export PGHOST="$work" PGDATABASE=postgres PGDATA="$work/primary"
export WALG_FILE_PREFIX="$work/archive" WALG_DELTA_MAX_STEPS=1 WALG_USE_WAL_DELTA=false
export WALG_CONFIG_PATH="$work/walg.json"
policy="$work/retention.yaml"

cleanup() {
    if [ -f "$PGDATA/postmaster.pid" ]; then
        pg_ctl -D "$PGDATA" -m immediate -w stop || return
    fi
    case "$work" in /tmp/walg-policy.????????) rm -rf -- "$work" ;; esac
}
trap cleanup EXIT

mkdir "$WALG_FILE_PREFIX"
printf '{}\n' > "$WALG_CONFIG_PATH"
initdb -D "$PGDATA" --no-locale
printf "%s\n" "listen_addresses = ''" "unix_socket_directories = '$PGHOST'" \
    "archive_mode = on" "archive_command = 'wal-g wal-push %p'" >> "$PGDATA/postgresql.conf"
pg_ctl -D "$PGDATA" -w start
psql -X -v ON_ERROR_STOP=1 -c 'CREATE TABLE policy_test(i int); INSERT INTO policy_test VALUES (1)'
wal-g backup-push "$PGDATA" --full
psql -X -v ON_ERROR_STOP=1 -c 'INSERT INTO policy_test VALUES (2)'
wal-g backup-push "$PGDATA" --full
psql -X -v ON_ERROR_STOP=1 -c 'INSERT INTO policy_test VALUES (3)'
wal-g backup-push "$PGDATA"

# A row written after the delta must be recovered from archived WAL.
psql -X -v ON_ERROR_STOP=1 -c 'INSERT INTO policy_test VALUES (4)'
pg_ctl -D "$PGDATA" -m fast -w stop
printf '%s\n' 'version: 1' 'retain: {last: 1}' > "$policy"
if wal-g delete policy --file "$policy" --use-sentinel-time > "$work/error" 2>&1; then
    exit 1
fi
test "$(grep -c 'always uses backup finish time' "$work/error")" -eq 1
if grep -q 'Usage:' "$work/error"; then exit 1; fi
if wal-g delete policy > "$work/missing" 2>&1; then exit 1; fi
grep -q 'required flag.*file' "$work/missing"
if WALG_TARGET_STORAGE=missing wal-g delete policy --file "$policy" > "$work/target" 2>&1; then
    exit 1
fi
grep -q 'unknown storage' "$work/target"
WALG_TARGET_STORAGE=missing wal-g delete policy --target-storage default --file "$policy"
test "$(wal-g backup-list | grep -c '^base_')" -eq 3
wal-g delete policy --file "$policy" --confirm
test "$(wal-g backup-list | grep -c '^base_')" -eq 2
wal-g backup-list | grep '^base_.*_D_'
wal-g delete policy --file "$policy" --confirm

export PGDATA="$work/restored"
wal-g backup-fetch "$PGDATA" LATEST
echo "restore_command = 'wal-g wal-fetch %f %p'" | write_recovery_settings "$PGDATA"
pg_ctl -D "$PGDATA" -o "-c archive_mode=off" -w start
# pg_ctl can return while the server is still in archive recovery.
attempt=0
until [ "$(psql -XAt -c 'SELECT pg_is_in_recovery()' 2>/dev/null)" = f ]; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then exit 1; fi
    sleep 1
done
test "$(psql -XAt -v ON_ERROR_STOP=1 -c 'SELECT array_agg(i ORDER BY i) FROM policy_test')" = '{1,2,3,4}'
pg_ctl -D "$PGDATA" -m fast -w stop
