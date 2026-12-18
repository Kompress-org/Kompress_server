#!/usr/bin/env bash
set -euo pipefail

tmp=$1
shift
port=55434
password=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
initdb -D "$tmp/data" --username=postgres --encoding=UTF8 --no-sync \
    --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(echo "$password") >/dev/null

cleanup() {
    if [[ -f "$tmp/data/postmaster.pid" ]]; then
        pg_ctl -D "$tmp/data" -m immediate -w stop >/dev/null
    fi
}
trap cleanup EXIT
pg_ctl -D "$tmp/data" -l "$tmp/postgres.log" \
    -o "-h 127.0.0.1 -p $port -k $tmp -c statement_timeout=30s -c max_parallel_workers_per_gather=0" \
    -w start || { tail -n 20 "$tmp/postgres.log"; exit 1; }

export TEST_DATABASE_URL="postgres://postgres:$password@127.0.0.1:$port/multi_rust_test"
export DATABASE_URL="$TEST_DATABASE_URL"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-6}"
if [[ ! ${RUST_TEST_THREADS:-} =~ ^[1-5]$ ]]; then
    export RUST_TEST_THREADS=5
fi
sqlx database create
sqlx migrate run
"$@"
