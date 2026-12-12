#!/bin/sh
# A throwaway PostgreSQL (docker, port 55442 on 127.0.0.1) that asks for MD5,
# cleartext, SCRAM and no password, depending on the role, so the authentication
# paths the shared test server never takes can be exercised:
#   tests/auth_server.sh start     # prints the env to export
#   tests/auth_server.sh stop
set -e
NAME=qa-rust-auth
PORT=${PGFLOWRS_TEST_AUTH_PORT:-55442}
DIR=${TMPDIR:-/tmp}/qa-rust-authpg
IMAGE=${PGFLOWRS_TEST_AUTH_IMAGE:-postgres:17-alpine}   # any postgres image with the stock entrypoint
case "$1" in
start)
  mkdir -p "$DIR"
  cat > "$DIR/pg_hba.conf" <<HBA
local all all trust
host all u_md5 all md5
host all u_clear all password
host all u_scram all scram-sha-256
host all u_trust all trust
HBA
  docker rm -f $NAME >/dev/null 2>&1 || true
  docker run -d --name $NAME -p 127.0.0.1:$PORT:5432 -e POSTGRES_PASSWORD=unused \
    -v "$DIR/pg_hba.conf:/hba/pg_hba.conf:ro" $IMAGE \
    -c hba_file=/hba/pg_hba.conf -c password_encryption=md5 -c listen_addresses='*' >/dev/null
  i=0
  until docker logs $NAME 2>&1 | grep -q 'PostgreSQL init process complete' && \
        docker exec $NAME psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do
    i=$((i+1)); [ $i -gt 90 ] && { echo "server did not start" >&2; exit 1; }; sleep 1
  done
  docker exec -i $NAME psql -U postgres -v ON_ERROR_STOP=1 -q <<SQL
create role u_md5 login password 'pw_md5';
create role u_clear login password 'pw_clear';
set password_encryption = 'scram-sha-256';
create role u_scram login password 'pw_scram';
create role u_trust login;
SQL
  echo "export PGFLOWRS_TEST_AUTH_PORT=$PORT"
  ;;
stop)
  docker rm -f $NAME >/dev/null 2>&1 || true
  rm -rf "$DIR"
  ;;
*) echo "usage: $0 start|stop" >&2; exit 2;;
esac
