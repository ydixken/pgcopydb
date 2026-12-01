#!/bin/sh
set -eu

key=$(mktemp)
trap 'rm -f "$key"' 0

fetch_key() {
    curl -fsS "$@" -o "$key" https://www.postgresql.org/media/keys/ACCC4CF8.asc
}

# Retry a partial transfer once over HTTP/1.1.
fetch_key || {
    rc=$?
    [ "$rc" -eq 18 ] || exit "$rc"
    sleep 1
    fetch_key --http1.1
}
apt-key add - < "$key"
