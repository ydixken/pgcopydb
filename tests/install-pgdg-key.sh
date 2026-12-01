#!/bin/sh
set -eu

key=$(mktemp)
trap 'rm -f "$key"' 0

fetch_key() {
    curl -fsS -o "$key" https://www.postgresql.org/media/keys/ACCC4CF8.asc
}

# Retry one partial transfer before importing the completed key.
fetch_key || {
    rc=$?
    [ "$rc" -eq 18 ] || exit "$rc"
    sleep 1
    fetch_key
}
apt-key add - < "$key"
