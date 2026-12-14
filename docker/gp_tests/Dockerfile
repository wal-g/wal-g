FROM wal-g/golang:latest AS build
WORKDIR /go/src/github.com/wal-g/wal-g

COPY go.mod go.mod
COPY vendor/ vendor/
COPY internal/ internal/
COPY pkg/ pkg/
COPY cmd/ cmd/
COPY main/ main/
COPY utility/ utility/
COPY Makefile Makefile

# we test wal-g logic, not our deps. So, no brotli in these tests.
RUN make ENABLE_RACE_DETECTION=1 gp_build

FROM wal-g/gp:latest

USER root

# Test with a real GP-aware producer; stock pgBackRest cannot back up GP6.
ARG PGBACKREST_GP_REV=50901771c9fac025f53c271e4d44de6609963517
RUN apt-get update && apt-get install -y --no-install-recommends libbz2-dev liblz4-dev libssh2-1-dev libssl-dev libxml2-dev libyaml-dev libzstd-dev pkg-config zlib1g-dev \
 && mkdir /tmp/pgbackrest-src \
 && curl -fsSL --retry 3 "https://codeload.github.com/arenadata/pgbackrest/tar.gz/${PGBACKREST_GP_REV}" -o /tmp/pgbackrest-src/source.tar.gz \
 && tar -xzf /tmp/pgbackrest-src/source.tar.gz --strip-components=1 -C /tmp/pgbackrest-src \
 && cd /tmp/pgbackrest-src/src \
 && /bin/bash -ec 'source /usr/local/gpdb_src/greenplum_path.sh; ./configure; make -sj2; make install; pgbackrest version'

COPY docker/pg/PGP_KEY /tmp/PGP_KEY
COPY docker/pg/gpg.conf /home/gpadmin/.gnupg/gpg.conf
COPY docker/pg/gpg-agent.conf /home/gpadmin/.gnupg/gpg-agent.conf

COPY --from=build /go/src/github.com/wal-g/wal-g/main/gp/wal-g /usr/bin/

COPY docker/gp_tests/scripts/ /tmp
COPY docker/pg_tests/scripts/tests/test_functions/prepare_config.sh /tmp/tests/test_functions/
COPY docker/pg_tests/scripts/scripts/ /tmp/pg_scripts

RUN chmod 777 /tmp/configs/

RUN mkdir -p /var/log/
RUN chmod 777 /var/log/

RUN /bin/bash -c 'sudo chmod +x -R /tmp/tests; chmod +x /tmp/run_integration_tests.sh'

CMD su gpadmin bash -c '/tmp/run_integration_tests.sh'
