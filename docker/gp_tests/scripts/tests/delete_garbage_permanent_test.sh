#!/bin/bash
set -e -x
. /tmp/tests/test_functions/prepare_config.sh
CONFIG_FILE="/tmp/configs/delete_garbage_permanent_test_config.json"

TMP_CONFIG="/tmp/configs/tmp_config.json"
prepare_config "${CONFIG_FILE}" "${TMP_CONFIG}"
source /tmp/tests/test_functions/util.sh

bootstrap_gp_cluster
setup_wal_archiving
enable_pitr_extension

SEGMENTS="seg-1 seg0 seg1 seg2"

wal-g --config=${TMP_CONFIG} delete everything FORCE --confirm

wal_list() {
    wal-g --config=${TMP_CONFIG} st ls -r "segments_005/$1/wal_005/" \
        | grep -oE '[0-9A-F]{24}' | sort -u
}

snapshot() {
    for seg in $SEGMENTS; do
        wal_list "$seg" > "/tmp/wal_$1_$seg"
    done
}

wal_filter() {
    local mode=$1
    local limit=$2
    local wal
    while read -r wal; do
        if [[ "$mode" == "lt" && "$wal" < "$limit" ]] ||
           [[ "$mode" == "ge" && ! "$wal" < "$limit" ]]; then
            echo "$wal"
        fi
    done
}
switch_and_archive_wal() {
    psql -p 6000 -d postgres -c "SELECT pg_switch_xlog();"
    psql -p 6000 -d postgres -c "SELECT pg_switch_xlog() FROM gp_dist_random('gp_id');"

    local prev="" cur=""
    for _ in $(seq 1 40); do
        sleep 1
        cur=$(for seg in $SEGMENTS; do wal_list "$seg"; done | md5sum)

        if [ "$cur" = "$prev" ]; then
            return 0
        fi
        prev=$cur
    done
    return 1
}

assert_no_common() {
    ! comm -12 "$1" "$2" | grep -q .
}

insert_a_lot_of_data
switch_and_archive_wal
snapshot a

insert_data
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
BACKUP_1=$(wal-g --config=${TMP_CONFIG} backup-list | awk 'NR==2{print $1}')
switch_and_archive_wal
snapshot b1

insert_a_lot_of_data
switch_and_archive_wal
snapshot m

insert_data
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
BACKUP_2=$(wal-g --config=${TMP_CONFIG} backup-list | awk 'NR==3{print $1}')
switch_and_archive_wal
snapshot b2

insert_a_lot_of_data
switch_and_archive_wal
snapshot z

wal-g --config=${TMP_CONFIG} backup-mark "$BACKUP_1"

wal-g --config=${TMP_CONFIG} delete garbage --confirm
snapshot final

for seg in $SEGMENTS; do
    final="/tmp/wal_final_$seg"

    starts=$(wal-g --config=${TMP_CONFIG} st ls "segments_005/$seg/basebackups_005/" \
        | grep -oP 'base_\K[0-9A-F]{24}' | sort -u)
    start1=$(echo "$starts" | sed -n '1p')
    start2=$(echo "$starts" | sed -n '2p')

    wal_filter lt "$start1" < "/tmp/wal_a_$seg" > "/tmp/set_before_$seg"
    comm -13 "/tmp/wal_b1_$seg" "/tmp/wal_m_$seg" \
        | wal_filter lt "$start2" > "/tmp/set_between_$seg"
    wal_filter ge "$start2" < "/tmp/wal_z_$seg" > "/tmp/set_from_backup2_$seg"
    comm -13 "/tmp/wal_b2_$seg" "/tmp/wal_z_$seg" > "/tmp/set_after_$seg"

    for name in before between from_backup2 after; do
        if [ ! -s "/tmp/set_${name}_$seg" ]; then
            exit 1
        fi
    done

    assert_no_common "/tmp/set_before_$seg" "$final"
    assert_no_common "/tmp/set_between_$seg" "$final"
    grep -qx "$start1" "$final"

    missing=$(comm -23 "/tmp/set_from_backup2_$seg" "$final")
    if [ -n "$missing" ]; then
        exit 1
    fi
done

wal-g --config=${TMP_CONFIG} backup-list | grep -q "$BACKUP_2"
wal-g --config=${TMP_CONFIG} st ls basebackups_005/ | grep -q "${BACKUP_2}_restore_point.json"

stop_and_delete_cluster_dir

wal-g backup-fetch "$BACKUP_1" --in-place --config=${TMP_CONFIG}
start_cluster

psql -p 6000 -d test -c "SELECT COUNT(*) FROM heap;"

cleanup
rm ${TMP_CONFIG}
