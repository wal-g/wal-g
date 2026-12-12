#!/bin/bash
set -ex -o pipefail
source /tmp/tests/test_functions/util.sh

work=$(mktemp -d)
store="$work/backups"
mkdir "$store"
TMP_CONFIG="$work/walg.json"
# Use a private filesystem repository so we can inspect each segment's published manifests.
jq --arg store "$store" '{
    WALG_FILE_PREFIX: $store, PGDATABASE: "postgres", WALG_DELTA_MAX_STEPS: 5,
    WALG_GP_SEG_POLL_INTERVAL: "1s", WALG_GP_SEG_UPD_INTERVAL: "1s",
    WALG_GP_AOSEG_SIZE_THRESHOLD: 0
} + (with_entries(select(.key == "WALG_GP_RELATIVE_RECOVERY_CONF_PATH")))' \
    /tmp/configs/common_config.json > "$TMP_CONFIG"

sql() { psql -XAt -v ON_ERROR_STOP=1 -d test "$@"; }
backup() { wal-g --config="$TMP_CONFIG" backup-push "$@"; }
latest() { wal-g --config="$TMP_CONFIG" backup-list | awk 'END {print $1}'; }
sentinel() { echo "$store/basebackups_005/${1}_backup_stop_sentinel.json"; }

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
    local backup_name=$1 parent=$2 heap_delta=$3 ao_delta=$4
    local cluster id port segment dir heap_path ao_path co_path relpath paths
    cluster=$(sentinel "$backup_name")
    jq -e --arg parent "$parent" '.increment_from == $parent and any(.segments[]; .content_id >= 0)' "$cluster"

    while read -r id port segment; do
        dir="$store/segments_005/seg$id/basebackups_005/$segment"
        # Resolve filenodes on the primary that actually produced these manifests.
        paths=$(PGOPTIONS="-c $utility_role=utility" sql -F ' ' -p "$port" \
            -c "SELECT pg_relation_filepath('heap'), pg_relation_filepath('ao'), pg_relation_filepath('co')")
        read -r heap_path ao_path co_path <<< "$paths"
        test -n "$co_path"
        jq -e --arg name "/$heap_path" --argjson delta "$heap_delta" '
            .Files[$name] | . != null and (.IsIncremented == $delta) and (.IsSkipped == false)
        ' "$dir/files_metadata.json"
        for relpath in "$ao_path" "$co_path"; do
            jq -e --arg name "/$relpath" --argjson delta "$ao_delta" '
                [.Files | to_entries[] | select(.key == $name or (.key | startswith($name + "."))) | .value]
                | length > 0 and
                  (if $delta then any(.[]; .IsIncremented)
                   else all(.[]; (.IsIncremented | not)) end)
            ' "$dir/ao_files_metadata.json"
        done
    done < <(jq -r '.segments[] | select(.content_id >= 0) | [.content_id, .port, .backup_name] | @tsv' "$cluster")
}

bootstrap_gp_cluster
setup_wal_archiving
if declare -F enable_pitr_extension >/dev/null; then
    enable_pitr_extension
    utility_role=gp_session_role
else
    utility_role=gp_role
fi
insert_data
append_rows 100
backup --full
base=$(latest)

append_rows 5000
WALG_GP_HEAP_DELTA=false WALG_GP_AO_DELTA=true backup
ao_only=$(latest)
check_mixed_backup "$ao_only" "$base" false true
ao_rows=$(fingerprint)

append_rows 10000
WALG_GP_HEAP_DELTA=true WALG_GP_AO_DELTA=false backup
heap_only=$(latest)
check_mixed_backup "$heap_only" "$ao_only" true false
heap_rows=$(fingerprint)

WALG_GP_HEAP_DELTA=false WALG_GP_AO_DELTA=false backup
full=$(latest)
test "$full" != "$heap_only"
jq -e '.increment_from == null and (.segments | length > 0)' "$(sentinel "$full")"
while read -r id name; do
    jq -e '.DeltaFrom == null' "$store/segments_005/seg$id/basebackups_005/${name}_backup_stop_sentinel.json"
done < <(jq -r '.segments[] | [.content_id, .backup_name] | @tsv' "$(sentinel "$full")")

for target in "$ao_only" "$heap_only"; do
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
    if [[ "$target" == "$ao_only" ]]; then expected=$ao_rows; fi
    actual=$(fingerprint)
    test "$actual" = "$expected"
done

cleanup
rm -rf "$work"
