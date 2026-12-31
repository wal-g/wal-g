#!/bin/sh
set -e -x

. /tmp/tests/test_functions/pg_compat.sh
. /tmp/tests/test_functions/prepare_config.sh
prepare_config "/tmp/configs/unlogged_table_test_config.json"

# relation_path <relation> -> path relative to the data directory
relation_path() {
  psql -At -v ON_ERROR_STOP=1 -c "select pg_relation_filepath('$1');"
}

# assert_not_in_backup <path> - only the init fork of the relation was restored
assert_not_in_backup() {
  test -f "${PGDATA}/$1_init"
  for file in "$1" "$1_fsm" "$1_vm"; do
    if [ -e "${PGDATA}/$file" ]; then
      echo "Error: $file belongs to an unlogged relation and was stored in the backup"
      exit 1
    fi
  done
}

initdb ${PGDATA}

echo "archive_mode = on" >> ${PGDATA}/postgresql.conf
echo "archive_command = '/usr/bin/timeout 600 wal-g --config=${TMP_CONFIG} wal-push %p'" >> ${PGDATA}/postgresql.conf

pg_ctl -D ${PGDATA} -w start
/tmp/scripts/wait_while_pg_not_ready.sh

wal-g --config=${TMP_CONFIG} delete everything FORCE --confirm

mkdir -p /tmp/spaces/space
psql -v ON_ERROR_STOP=1 <<SQL
create tablespace space location '/tmp/spaces/space';
create table kept (id int primary key, name text);
insert into kept select i, 'name' || i from generate_series(1, 10000) i;
create unlogged table lost (id int primary key, name text);
insert into lost select i, 'name' || i from generate_series(1, 10000) i;
create unlogged table lost_in_space (id int) tablespace space;
insert into lost_in_space select generate_series(1, 10000);
SQL
psql -c "vacuum;"
psql -c "checkpoint;"

LOST=$(relation_path lost)
LOST_INDEX=$(relation_path lost_pkey)
LOST_IN_SPACE=$(relation_path lost_in_space)
KEPT=$(relation_path kept)

wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}

# The second backup is a delta one, both unlogged and permanent tables have changed.
psql -v ON_ERROR_STOP=1 -c "insert into kept select i, 'name' || i from generate_series(10001, 20000) i;"
psql -v ON_ERROR_STOP=1 -c "insert into lost select i, 'name' || i from generate_series(10001, 20000) i;"
sleep 1
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
wal-g --config=${TMP_CONFIG} backup-list | tail -n 1 | grep "_D_"
psql -At -c "select count(*), sum(id) from kept;" > /tmp/kept1

pkill -9 postgres
rm -rf ${PGDATA} /tmp/spaces/space/*

wal-g --config=${TMP_CONFIG} backup-fetch ${PGDATA} LATEST

test -f "${PGDATA}/${KEPT}"
assert_not_in_backup "${LOST}"
assert_not_in_backup "${LOST_INDEX}"
assert_not_in_backup "${LOST_IN_SPACE}"

echo "restore_command = 'wal-g --config=${TMP_CONFIG} wal-fetch \"%f\" \"%p\"'" | write_recovery_settings
pg_ctl -D ${PGDATA} -w start
/tmp/scripts/wait_while_pg_not_ready.sh

psql -At -c "select count(*), sum(id) from kept;" > /tmp/kept2
diff /tmp/kept1 /tmp/kept2

# Unlogged tables are empty and usable, as after a crash.
test "$(psql -At -c 'select count(*) from lost;')" = "0"
test "$(psql -At -c 'select count(*) from lost_in_space;')" = "0"
psql -v ON_ERROR_STOP=1 -c "insert into lost values (1, 'name');"
psql -v ON_ERROR_STOP=1 -c "insert into lost_in_space values (1);"
test "$(psql -At -c 'set enable_seqscan = off' -c 'select name from lost where id = 1;' | tail -1)" = "name"
psql -f /tmp/scripts/amcheck.sql -v "ON_ERROR_STOP=1" postgres

/tmp/scripts/drop_pg.sh
rm ${TMP_CONFIG}
echo "Unlogged table test success!!!!!!"
