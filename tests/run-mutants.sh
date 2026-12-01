#!/usr/bin/env bash

set -euo pipefail

selector=${CASE:-all}
pg=${PGVERSION:-16}
mutant_subdir=${PGCOPYDB_TEST_MUTANT_SUBDIR:-}
[[ -z $mutant_subdir || $mutant_subdir =~ ^[a-z0-9][a-z0-9-]*$ ]]
mutant_dir=mutants${mutant_subdir:+/$mutant_subdir}
shopt -s nullglob
patches=("$mutant_dir/"*.patch)
selected=
if [[ $selector != all && $selector =~ ^[a-z0-9][a-z0-9-]*$ && -f $mutant_dir/$selector.patch ]]; then
    selected=$selector
    patches=("$mutant_dir/$selected.patch")
fi
if [[ $selector == all && ! -f ${patches[0]:-} ]]; then
    echo 'No mutant patches found' >&2
    exit 1
fi

output=$(mktemp -d "${TMPDIR:-/tmp}/pgcopydb-mutants.XXXXXXXXXXXX")
suffix=$(printf '%s' "${output##*.}" | tr '[:upper:]' '[:lower:]')
project=pgcopydb-mutants-$suffix
volume=$project-artifacts
export PGCOPYDB_TEST_MUTANT_VOLUME=$volume
created=false

compose() { docker compose -p "$project" "$@"; }

cleanup() {
    local result=$? owner
    trap - EXIT
    if "$created"; then
        compose down --volumes --remove-orphans || result=1
        owner=$(docker volume inspect --format '{{ index .Labels "io.pgcopydb.test-owner" }}' "$volume") || owner=
        if [[ $owner == "$suffix" ]]; then
            docker volume rm "$volume" > /dev/null || result=1
        else
            printf 'Cannot verify ownership of mutant volume %s\n' "$volume" >&2
            result=1
        fi
    fi
    rm -r "$output" || result=1
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if docker volume inspect "$volume" > /dev/null 2>&1; then
    printf 'Mutant volume already exists: %s\n' "$volume" >&2
    exit 1
fi
docker volume create --label "io.pgcopydb.test-owner=$suffix" "$volume" > /dev/null
created=true

compose build --quiet --with-dependencies test
if [[ -z $selected ]]; then
    CASE=$selector PGCOPYDB_TEST_BINARY_DIR='' compose run --rm --remove-orphans test
    [[ $selector == all ]] || exit 0
    compose down --volumes --remove-orphans
fi

builder_ready=false
for mutant in "${patches[@]}"; do
    name=${mutant##*/}
    name=${name%.patch}
    scenario=$(sed -n 's/^# case: //p' "$mutant")
    check=$(sed -n 's/^# check: //p' "$mutant")
    if [[ ! $scenario =~ ^[a-z0-9][a-z0-9-]*$ || $scenario == all || -z $check || $check == *$'\n'* ]]; then
        printf 'Invalid case or check in %s\n' "$mutant" >&2
        exit 1
    fi

    min_pg=$(sed -n 's/^# min-pg: //p' "$mutant")
    if [[ -n $min_pg ]]; then
        if [[ ! $min_pg =~ ^[1-9][0-9]*$ || ! $pg =~ ^[1-9][0-9]*$ ]]; then
            printf 'Invalid PostgreSQL version for %s\n' "$mutant" >&2
            exit 1
        fi
        if (( pg < min_pg )); then
            printf 'N/A: %s requires PostgreSQL %s (using %s)\n' "$name" "$min_pg" "$pg"
            continue
        fi
    fi

    if ! "$builder_ready"; then
        compose build --quiet mutants
        builder_ready=true
    fi
    PGCOPYDB_TEST_MUTANT=$name compose run --rm --no-deps mutants

    result=0
    CASE=$scenario PGCOPYDB_TEST_BINARY_DIR="/mutants/$name" compose run --rm --remove-orphans test \
        > "$output/mutant.log" 2>&1 || result=$?
    cat "$output/mutant.log"
    if [[ $result -ne 1 ]] || ! grep -Fxq "FAIL: $check" "$output/mutant.log"; then
        printf 'Mutant %s exited %s and must fail at %s\n' "$name" "$result" "$check" >&2
        exit 1
    fi
    printf 'caught: %s\n' "$name"
    compose down --volumes --remove-orphans
done
