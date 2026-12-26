#!/bin/bash
set -e -x
. /tmp/tests/test_functions/prepare_config.sh
CONFIG_FILE="/tmp/configs/backup_mark_test_config.json"

TMP_CONFIG="/tmp/configs/tmp_config.json"
prepare_config "${CONFIG_FILE}" "${TMP_CONFIG}"
source /tmp/tests/test_functions/util.sh

bootstrap_gp_cluster
setup_wal_archiving
enable_pitr_extension

wal-g --config=${TMP_CONFIG} delete everything FORCE --confirm

is_permanent() {
    wal-g --config=${TMP_CONFIG} st cat "basebackups_005/$1_backup_stop_sentinel.json" \
        | grep -qE '"is_permanent": ?true'
}

insert_data
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
MARKED_BACKUP=$(wal-g --config=${TMP_CONFIG} backup-list | awk 'NR==2{print $1}')

if is_permanent "$MARKED_BACKUP"; then
    exit 1
fi

if wal-g --config=${TMP_CONFIG} backup-mark nonexistent_backup; then
    exit 1
fi

wal-g --config=${TMP_CONFIG} backup-mark "$MARKED_BACKUP"
if ! is_permanent "$MARKED_BACKUP"; then
    exit 1
fi

wal-g --config=${TMP_CONFIG} backup-mark "$MARKED_BACKUP"

insert_a_lot_of_data
for _ in 1 2 3
do
    insert_data
    wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
done
wal-g --config=${TMP_CONFIG} backup-list

LAST_BACKUP=$(wal-g --config=${TMP_CONFIG} backup-list | tail -n 1 | cut -f 1 -d " ")

wal-g --config=${TMP_CONFIG} delete before "$LAST_BACKUP" --confirm
wal-g --config=${TMP_CONFIG} backup-list

FIRST_BACKUP=$(wal-g --config=${TMP_CONFIG} backup-list | awk 'NR==2{print $1}')
if [ "$FIRST_BACKUP" != "$MARKED_BACKUP" ]; then
    exit 1
fi

stop_and_delete_cluster_dir
wal-g backup-fetch "$MARKED_BACKUP" --in-place --config=${TMP_CONFIG}
start_cluster
psql -p 6000 -d test -c "SELECT COUNT(*) FROM heap;"
psql -p 6000 -d test -c "SELECT COUNT(*) FROM ao;"
psql -p 6000 -d test -c "SELECT COUNT(*) FROM co;"

wal-g --config=${TMP_CONFIG} backup-mark -i "$MARKED_BACKUP"
if is_permanent "$MARKED_BACKUP"; then
    exit 1
fi

wal-g --config=${TMP_CONFIG} delete before "$LAST_BACKUP" --confirm
wal-g --config=${TMP_CONFIG} backup-list

if wal-g --config=${TMP_CONFIG} backup-list | grep -q "$MARKED_BACKUP"; then
    exit 1
fi

cleanup
rm ${TMP_CONFIG}