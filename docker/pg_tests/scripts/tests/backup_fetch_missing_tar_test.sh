#!/bin/sh
set -e -x

. /tmp/tests/test_functions/prepare_config.sh
prepare_config "/tmp/configs/backup_fetch_missing_tar_test_config.json"

RESTORE_DIR=/tmp/missing_tar_restore
PART_TAR='part_[0-9]*\.tar[.a-z0-9]*'
FETCH_OUTPUT=/tmp/backup_fetch_output

latest_backup_name() {
  wal-g --config=${TMP_CONFIG} backup-list | tail -n 1 | cut -f 1 -d " "
}

count_tars() {
  wal-g --config=${TMP_CONFIG} st ls "basebackups_005/$1/tar_partitions/" | grep -c "$2"
}

delete_tar() {
  TAR_PARTITIONS="basebackups_005/$1/tar_partitions"
  TAR=$(wal-g --config=${TMP_CONFIG} st ls "${TAR_PARTITIONS}/" | grep -o -m 1 "$2")
  test -n "${TAR}"
  wal-g --config=${TMP_CONFIG} st rm "${TAR_PARTITIONS}/${TAR}"
}

# Prints the name of a tar that holds only files of user tables (relfilenode >= 16384)
# of the database with the given OID. Partial restore still restores the system tables
# and other files of a database that is not restored.
database_tar() {
  wal-g --config=${TMP_CONFIG} st cat "basebackups_005/$1/files_metadata.json" |
    jq -r --arg re "^/base/$2/(?<relfilenode>[0-9]+)" '
      .TarFileSets | to_entries[]
      | select((.value | length) > 0 and
          all(.value[]; (capture($re) // null) as $c | $c != null and ($c.relfilenode | tonumber) >= 16384))
      | .key' |
    head -n 1
}

expect_fetch_failure() {
  EXPECTED_STATUS=$1
  BACKUP=$2
  MESSAGE=$3
  shift 3
  rm -rf ${RESTORE_DIR}
  wal-g --config=${TMP_CONFIG} backup-fetch ${RESTORE_DIR} "${BACKUP}" "$@" > ${FETCH_OUTPUT} 2>&1 && EXIT_STATUS=$? || EXIT_STATUS=$?
  cat ${FETCH_OUTPUT}
  if [ "${EXIT_STATUS}" -ne "${EXPECTED_STATUS}" ]; then
    echo "Error: backup-fetch of ${BACKUP} exited with ${EXIT_STATUS}, expected ${EXPECTED_STATUS}"
    exit 1
  fi
  grep "${MESSAGE}" ${FETCH_OUTPUT}
}

expect_fetch_success() {
  BACKUP=$1
  shift
  rm -rf ${RESTORE_DIR}
  wal-g --config=${TMP_CONFIG} backup-fetch ${RESTORE_DIR} "${BACKUP}" "$@" > ${FETCH_OUTPUT} 2>&1 && EXIT_STATUS=$? || EXIT_STATUS=$?
  cat ${FETCH_OUTPUT}
  if [ "${EXIT_STATUS}" -ne 0 ]; then
    echo "Error: backup-fetch of ${BACKUP} failed"
    exit 1
  fi
  grep "Backup extraction complete" ${FETCH_OUTPUT}
}

expect_partial_fetch() {
  expect_fetch_success "$@"
  grep "tars missing in storage will not be restored" ${FETCH_OUTPUT}
}

start_restored() {
  chmod 700 ${RESTORE_DIR}
  echo "restore_command = 'wal-g --config=${TMP_CONFIG} wal-fetch %f %p'" >> ${RESTORE_DIR}/postgresql.auto.conf
  touch ${RESTORE_DIR}/recovery.signal
  pg_ctl -D ${RESTORE_DIR} -o "-p 5433 -c archive_mode=off" -w -t 180 start
  test "$(psql -p 5433 -t -A -c "SELECT count(*) FROM pgbench_accounts" postgres)" = "$1"
  pg_ctl -D ${RESTORE_DIR} -m fast -w stop
}

# Used only where the code of the two unpack orders differs (unwrapOld and unwrapNew,
# GetFetcherOld and GetFetcherNew): missing tars are found by the files to extract
# provider that both of them call.
both_unpack_orders() {
  "$@"
  "$@" --reverse-unpack
}

initdb ${PGDATA}
echo "archive_mode = on" >> ${PGDATA}/postgresql.conf
echo "archive_command = '/usr/bin/timeout 600 /usr/bin/wal-g --config=${TMP_CONFIG} wal-push %p'" >> ${PGDATA}/postgresql.conf
echo "archive_timeout = 600" >> ${PGDATA}/postgresql.conf
pg_ctl -D ${PGDATA} -w start
/tmp/scripts/wait_while_pg_not_ready.sh

wal-g --config=${TMP_CONFIG} st rm / --target=all || true

psql -c "CREATE DATABASE first" postgres
psql -c "CREATE DATABASE second" postgres
# Several tables larger than WALG_TAR_SIZE_THRESHOLD, so that the database composer
# packs some of them into tars without other files.
for DB in first second; do
  for TBL in tbl1 tbl2 tbl3; do
    psql -c "CREATE TABLE ${TBL} (data integer); INSERT INTO ${TBL} SELECT * FROM generate_series(1, 100000)" ${DB}
  done
done
pgbench -i -s 4 postgres

wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full
FULL_BACKUP=$(latest_backup_name)
test "$(count_tars "${FULL_BACKUP}" "${PART_TAR}")" -ge 2

pgbench -i -s 4 postgres
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
DELTA_BACKUP=$(latest_backup_name)
echo "${DELTA_BACKUP}" | grep "_D_"

# A tar of the delta backup is missing: the base backup is extracted first, then the delta check fails.
delete_tar "${DELTA_BACKUP}" "${PART_TAR}"
expect_fetch_failure 1 "${DELTA_BACKUP}" "missing in storage" --fail-on-tars-check
grep "Backup extraction complete" ${FETCH_OUTPUT}

# With reverse delta unpack the delta backup is checked first, so nothing is extracted.
expect_fetch_failure 1 "${DELTA_BACKUP}" "missing in storage" --fail-on-tars-check --reverse-unpack
if grep "Backup extraction complete" ${FETCH_OUTPUT}; then
  echo "Error: a backup was extracted before the missing tar was found"
  exit 1
fi
expect_fetch_failure 1 "${DELTA_BACKUP}" "missing in storage" --fail-on-tars-check --reverse-unpack --skip-redundant-tars

delete_tar "${FULL_BACKUP}" "${PART_TAR}"
expect_fetch_failure 1 "${FULL_BACKUP}" "missing in storage" --fail-on-tars-check

# Without --fail-on-tars-check the remaining tars are extracted with a warning.
both_unpack_orders expect_partial_fetch "${FULL_BACKUP}"

# pg_control.tar is missing while backup_label.tar is in place.
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full
BACKUP=$(latest_backup_name)
delete_tar "${BACKUP}" 'pg_control\.tar[.a-z0-9]*'
both_unpack_orders expect_fetch_failure 1 "${BACKUP}" "Expect pg_control archive, but not found"

wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full
BACKUP=$(latest_backup_name)
delete_tar "${BACKUP}" 'backup_label\.tar[.a-z0-9]*'
both_unpack_orders expect_fetch_failure 1 "${BACKUP}" "missing in storage"

# pg_control and backup_label are taken from the restored backup, not from its parent.
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full
PARENT_BACKUP=$(latest_backup_name)
pgbench -i -s 4 postgres
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
BACKUP=$(latest_backup_name)
echo "${BACKUP}" | grep "_D_"
delete_tar "${PARENT_BACKUP}" 'pg_control\.tar[.a-z0-9]*'
delete_tar "${PARENT_BACKUP}" 'backup_label\.tar[.a-z0-9]*'
both_unpack_orders expect_fetch_success "${BACKUP}" --fail-on-tars-check
expect_fetch_success "${BACKUP}" --fail-on-tars-check --reverse-unpack --skip-redundant-tars
start_restored 400000

wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full --copy-composer
BACKUP=$(latest_backup_name)
delete_tar "${BACKUP}" 'copy_[0-9]*\.tar[.a-z0-9]*'
expect_fetch_failure 1 "${BACKUP}" "missing in storage" --fail-on-tars-check

wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full --rating-composer
BACKUP=$(latest_backup_name)
delete_tar "${BACKUP}" "${PART_TAR}"
expect_fetch_failure 1 "${BACKUP}" "missing in storage" --fail-on-tars-check

# Partial restore: a missing tar of a database that is not restored is not an error,
# a missing tar of a restored database is. --restore-only always uses reverse delta unpack.
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full --database-composer
BACKUP=$(latest_backup_name)
FIRST_OID=$(psql -t -A -c "SELECT oid FROM pg_database WHERE datname = 'first'" postgres)
SECOND_OID=$(psql -t -A -c "SELECT oid FROM pg_database WHERE datname = 'second'" postgres)
SECOND_TAR=$(database_tar "${BACKUP}" "${SECOND_OID}")
test -n "${SECOND_TAR}"
wal-g --config=${TMP_CONFIG} st rm "basebackups_005/${BACKUP}/tar_partitions/${SECOND_TAR}"
expect_fetch_success "${BACKUP}" --restore-only=first --fail-on-tars-check
FIRST_TAR=$(database_tar "${BACKUP}" "${FIRST_OID}")
test -n "${FIRST_TAR}"
wal-g --config=${TMP_CONFIG} st rm "basebackups_005/${BACKUP}/tar_partitions/${FIRST_TAR}"
expect_fetch_failure 1 "${BACKUP}" "missing in storage" --restore-only=first --fail-on-tars-check

# A backup without files metadata cannot be checked: backup-fetch works as before.
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} --full --without-files-metadata
BACKUP=$(latest_backup_name)
test "$(count_tars "${BACKUP}" "${PART_TAR}")" -ge 2
delete_tar "${BACKUP}" "${PART_TAR}"
expect_fetch_success "${BACKUP}"

rm -rf ${RESTORE_DIR}
/tmp/scripts/drop_pg.sh
rm ${TMP_CONFIG}
