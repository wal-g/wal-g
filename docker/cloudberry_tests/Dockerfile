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
# Note: `-race` fails on ARM64 when ubuntu:bionic used: race runtime needs outline-atomics
# helpers from libgcc 10+, which the bionic-based wal-g/golang base doesn't have.
RUN make $( [ "$(uname -m)" = "x86_64" ] && echo ENABLE_RACE_DETECTION=1 ) gp_build

FROM wal-g/cloudberry:latest

USER root

COPY docker/pg/PGP_KEY /tmp/PGP_KEY
COPY docker/pg/gpg.conf /home/gpadmin/.gnupg/gpg.conf
COPY docker/pg/gpg-agent.conf /home/gpadmin/.gnupg/gpg-agent.conf

COPY --from=build /go/src/github.com/wal-g/wal-g/main/gp/wal-g /usr/bin/

COPY docker/cloudberry_tests/scripts/ /tmp
COPY docker/common/independent_delta_test.sh /tmp/tests/
COPY docker/pg_tests/scripts/tests/test_functions/prepare_config.sh /tmp/tests/test_functions/
COPY docker/pg_tests/scripts/scripts/ /tmp/pg_scripts

RUN chmod 777 /tmp/configs/

RUN mkdir -p /var/log/
RUN chmod 777 /var/log/

RUN /bin/bash -c 'sudo chmod +x -R /tmp/tests; chmod +x /tmp/run_integration_tests.sh'

CMD su gpadmin bash -c '/tmp/run_integration_tests.sh'
