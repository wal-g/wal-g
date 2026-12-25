#!/bin/sh
set -e -x

. /tmp/tests/test_functions/pg_compat.sh

. /tmp/tests/test_functions/prepare_config.sh
prepare_config "/tmp/configs/delta_backup_fullscan_test_config.json"

initdb ${PGDATA}

echo "archive_mode = on" >> ${PGDATA}/postgresql.conf
echo "archive_command = '/usr/bin/timeout 600 /usr/bin/wal-g --config=${TMP_CONFIG} wal-push %p'" >> ${PGDATA}/postgresql.conf
echo "archive_timeout = 600" >> ${PGDATA}/postgresql.conf

pg_ctl -D ${PGDATA} -w start

wal-g --config=${TMP_CONFIG} delete everything FORCE --confirm

pgbench -i -s 4 postgres
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}

pgbench -i -s 8 postgres
dump_all /tmp/dump1
pgbench -c 2 -T 100000000 -S &
sleep 1
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA}
/tmp/scripts/drop_pg.sh

wal-g --config=${TMP_CONFIG} backup-fetch ${PGDATA} LATEST

echo "restore_command = 'echo \"WAL file restoration: %f, %p\"&& /usr/bin/wal-g --config=${TMP_CONFIG} wal-fetch \"%f\" \"%p\"'" | write_recovery_settings

pg_ctl -D ${PGDATA} -w start

/tmp/scripts/wait_while_pg_not_ready.sh

dump_all /tmp/dump2

compare_dumps /tmp/dump1 /tmp/dump2

psql -f /tmp/scripts/amcheck.sql -v "ON_ERROR_STOP=1" postgres
wal-g --config=${TMP_CONFIG} delete everything FORCE --confirm
/tmp/scripts/drop_pg.sh

# check that we can't make a backup if storage has a backup with a higher LSN

# create db
initdb ${PGDATA}
pg_resetwal -l 000000010000000000000010 ${PGDATA}
echo "archive_mode = on" >> ${PGDATA}/postgresql.conf
echo "archive_command = '/usr/bin/timeout 600 /usr/bin/wal-g --config=${TMP_CONFIG} wal-push %p'" >> ${PGDATA}/postgresql.conf
echo "archive_timeout = 600" >> ${PGDATA}/postgresql.conf
pg_ctl -D ${PGDATA} -w start
pgbench -i -s 1 postgres

# make fullbackup
wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} -f

#delete that db
pg_ctl -D ${PGDATA} -w stop
rm -rf ${PGDATA}

# create new db
initdb ${PGDATA}
echo "archive_mode = on" >> ${PGDATA}/postgresql.conf
echo "archive_command = '/usr/bin/timeout 600 /usr/bin/wal-g --config=${TMP_CONFIG} wal-push %p'" >> ${PGDATA}/postgresql.conf
echo "archive_timeout = 600" >> ${PGDATA}/postgresql.conf
pg_ctl -D ${PGDATA} -w start
pgbench -i -s 1 postgres

# try to make delta and full backups
for full_flag in "" "-f"; do
  if wal-g --config=${TMP_CONFIG} backup-push ${PGDATA} ${full_flag} 2> /tmp/2; then
    echo "backup-push must fail"
    exit 1
  fi
  # check error
  grep "with a higher timeline or LSN than the new backup" /tmp/2
done

rm ${TMP_CONFIG}
/tmp/scripts/drop_pg.sh
