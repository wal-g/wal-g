#!/bin/bash
set -ex -o pipefail
source /tmp/tests/test_functions/util.sh

source /tmp/tests/test_functions/prepare_config.sh
prepare_config /tmp/configs/heap_only_delta_test_config.json

sql() { psql -XAt -v ON_ERROR_STOP=1 -d test "$@"; }
backup() { wal-g --config="$TMP_CONFIG" backup-push "$@"; }
latest() { wal-g --config="$TMP_CONFIG" backup-list | awk 'END {print $1}'; }
metadata() { wal-g --config="$TMP_CONFIG" st cat "$1"; }

append_rows() {
    local start=$1
    sql <<SQL
INSERT INTO heap SELECT i FROM generate_series($start, $start+4095) i;
INSERT INTO ao SELECT i, i FROM generate_series($start, $start+4095) i;
INSERT INTO co SELECT i, i FROM generate_series($start, $start+4095) i;
CHECKPOINT;
SQL
}

fingerprint() {
    sql <<'SQL'
SELECT 'heap', md5(string_agg(t::text, ',' ORDER BY a)) FROM heap t
UNION ALL SELECT 'ao', md5(string_agg(t::text, ',' ORDER BY a)) FROM ao t
UNION ALL SELECT 'co', md5(string_agg(t::text, ',' ORDER BY a)) FROM co t
ORDER BY 1;
SQL
}

check_mixed_backup() {
    local backup_name=$1 parent=$2 ao_delta=$3
    local cluster id port segment dir heap_path ao_path co_path relpath paths ao_files
    cluster=$(metadata "basebackups_005/${backup_name}_backup_stop_sentinel.json")
    jq -e --arg parent "$parent" '.increment_from == $parent and any(.segments[]; .content_id >= 0)' <<< "$cluster"

    while read -r id port segment; do
        dir="segments_005/seg$id/basebackups_005/$segment"
        # Resolve filenodes on the primary that actually produced these manifests.
        paths=$(PGOPTIONS="-c gp_session_role=utility" sql -F ' ' -p "$port" \
            -c "SELECT pg_relation_filepath('heap'), pg_relation_filepath('ao'), pg_relation_filepath('co')")
        read -r heap_path ao_path co_path <<< "$paths"
        test -n "$co_path"
        metadata "$dir/files_metadata.json" | jq -e --arg name "/$heap_path" '
            .Files[$name] | . != null and (.IsIncremented == true) and (.IsSkipped == false)
        '
        ao_files=$(metadata "$dir/ao_files_metadata.json")
        for relpath in "$ao_path" "$co_path"; do
            jq -e --arg name "/$relpath" --argjson delta "$ao_delta" '
                [.Files | to_entries[] | select(.key == $name or (.key | startswith($name + "."))) | .value]
                | length > 0 and
                  (if $delta then any(.[]; .IsIncremented)
                   else all(.[]; (.IsIncremented | not)) end)
            ' <<< "$ao_files"
        done
    done < <(jq -r '.segments[] | select(.content_id >= 0) | [.content_id, .port, .backup_name] | @tsv' <<< "$cluster")
}

bootstrap_gp_cluster
setup_wal_archiving
enable_pitr_extension
wal-g --config="$TMP_CONFIG" delete everything FORCE --confirm
insert_data
append_rows 100
WALG_GP_AO_DELTA=false backup
base=$(latest)
metadata "basebackups_005/${base}_backup_stop_sentinel.json" | jq -e '.increment_from == null'

append_rows 5000
backup
with_ao=$(latest)
check_mixed_backup "$with_ao" "$base" true
ao_rows=$(fingerprint)

append_rows 10000
WALG_GP_AO_DELTA=false backup
heap_only=$(latest)
check_mixed_backup "$heap_only" "$with_ao" false
heap_rows=$(fingerprint)

for target in "$with_ao" "$heap_only"; do
    stop_and_delete_cluster_dir
    wal-g --config="$TMP_CONFIG" backup-fetch "$target" --in-place
    # Each restore forks a timeline. Keep its WAL out of the archive used by the next restore.
    for entry in "${SEGMENTS_DIRS[@]}"; do
        read -r _ datadir <<< "$entry"
        echo "archive_command = '/bin/true'" >> "$datadir/postgresql.conf"
    done
    prepare_cluster
    start_cluster
    expected=$heap_rows
    if [[ "$target" == "$with_ao" ]]; then expected=$ao_rows; fi
    actual=$(fingerprint)
    test "$actual" = "$expected"
done

cleanup
rm "$TMP_CONFIG"
