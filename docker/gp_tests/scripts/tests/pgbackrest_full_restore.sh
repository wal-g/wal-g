#!/bin/bash
# A real external backup, including the WAL generated after backup stop.
set -eo pipefail
source /tmp/tests/test_functions/util.sh
export WITH_MIRRORS=false WITH_STANDBY=false
bootstrap_gp_cluster
work=$(mktemp -d)
sql() { psql -XAt -v ON_ERROR_STOP=1 -d postgres -p 6000 "$@"; }
br() { PGOPTIONS='-c gp_session_role=utility' pgbackrest --config="$work/br.conf" "$@"; }
wg() { wal-g --config "$work/walg.json" pgbackrest "$@"; }
sql -F '|' -c "select content,port,datadir from gp_segment_configuration where role='p' order by content" > "$work/topology"
test "$(wc -l < "$work/topology")" -ge 3
test "$(sql -c "select count(*) from gp_segment_configuration where role='m'")" = 0
mkdir "$work/repo"
echo "{\"WALG_FILE_PREFIX\":\"$work/repo\"}" > "$work/walg.json"
cat > "$work/br.conf" <<EOF
[global]
fork=GPDB
repo1-path=$work/repo
repo1-bundle=y
repo1-block=n
repo1-retention-full=1
compress-type=gz
checksum-page=n
start-fast=y
log-path=$work
EOF
while IFS='|' read -r id port dir; do
    printf '\n[seg%s]\npg1-port=%s\npg1-path=%s\n' "$id" "$port" "$dir" >> "$work/br.conf"
    printf "\nwal_level=archive\narchive_mode=on\narchive_command='PGOPTIONS=\"-c gp_session_role=utility\" /usr/local/bin/pgbackrest --config=%s/br.conf --stanza=seg%s archive-push %%p'\n" "$work" "$id" >> "$dir/postgresql.conf"
done < "$work/topology"
stop_cluster
start_cluster
sql -c "create extension gp_pitr"
sql -c "create table probe(k int) distributed by(k)"
sql -c "insert into probe select generate_series(1,100)"
while IFS='|' read -r id port dir; do
    br --stanza="seg$id" stanza-create
    br --stanza="seg$id" --type=full backup
    br --stanza="seg$id" --output=json info | jq -er '.[0].backup[-1].label' > "$work/label.$id"
    br --stanza="seg$id" --output=json info | jq -er '.[0].archive[-1].id' > "$work/archive.$id"
done < "$work/topology"
sql -c "insert into probe select generate_series(101,200)"
sql -c "select gp_segment_id,k from probe order by k" > "$work/expected"
test "$(cut -d '|' -f1 "$work/expected" | sort -u | wc -l)" -ge 2
sql -F '|' -c "select gp_segment_id,pg_xlogfile_name(restore_lsn) from gp_create_restore_point('walg_gp_ci')" > "$work/points"
diff <(cut -d '|' -f1 "$work/topology" | sort) <(cut -d '|' -f1 "$work/points" | sort)
sql -c "insert into probe values (201)"
sql -c "select pg_switch_xlog() union all select pg_switch_xlog() from gp_dist_random('gp_id')"
while IFS='|' read -r id wal; do
    deadline=$((SECONDS+120))
    until wg wal-fetch "seg$id" "$(cat "$work/archive.$id")" "$wal" "$work/probe.$id"; do
        if (( SECONDS >= deadline )); then exit 1; fi
        sleep 1
    done
done < "$work/points"
stop_cluster
while IFS='|' read -r id port dir; do
    mv "$dir" "$work/original.$id"
    wg backup-fetch "seg$id" "$(cat "$work/label.$id")" "$dir"
    echo "archive_mode=off" >> "$dir/postgresql.conf"
    cat > "$dir/recovery.conf" <<EOF
restore_command = '/usr/bin/wal-g --config $work/walg.json pgbackrest wal-fetch seg$id $(cat "$work/archive.$id") "%f" "%p"'
recovery_target_name = 'walg_gp_ci'
EOF
done < "$work/topology"
start_cluster
sql -c "select gp_segment_id,k from probe order by k" > "$work/actual"
diff -u "$work/expected" "$work/actual"
cleanup
