#! /bin/bash

set -x
set -e

# This script expects the following environment variables to be set:
#
#  - PGCOPYDB_SOURCE_PGURI
#  - PGCOPYDB_TARGET_PGURI
#  - PGCOPYDB_TABLE_JOBS
#  - PGCOPYDB_INDEX_JOBS

# make sure source and target databases are ready
pgcopydb ping --source ${POSTGRES_SOURCE} --target ${POSTGRES_TARGET}

psql -a ${POSTGRES_SOURCE} <<EOF
create role pagila NOSUPERUSER CREATEDB NOCREATEROLE LOGIN PASSWORD '0wn3d';
create database pagila owner pagila;
EOF

# copying roles needs superuser
# and we use the postgres database here still
pgcopydb copy roles --source ${POSTGRES_SOURCE} --target ${POSTGRES_TARGET}

# now create the pagila database on the target, owned by new role pagila
psql ${POSTGRES_TARGET} <<EOF
create database pagila owner pagila;
EOF

# create extensions on the source pagila database (needs superuser)
psql -a -1 ${PGCOPYDB_SOURCE_PGURI_SU} <<EOF
create extension intarray cascade;
create extension postgis cascade;
create schema foo;
create extension hstore with schema foo cascade;
EOF

# create schemas for extensions on the target pagila database (needs superuser)
psql -a -1 ${PGCOPYDB_TARGET_PGURI_SU} <<EOF
create schema foo;
EOF

#
# create extension pg_partman cascade;
# create extension postgis_tiger_geocoder cascade;
#
# At the moment we don't have full support for pg_partman or
# postgis_tiger_geocoder without being superuser, because of a pg_dump
# limitation when it comes to extensions.
#
# pg_dump: error: query failed: ERROR:  permission denied for schema tiger
# pg_dump: error: query was: LOCK TABLE tiger.geocode_settings IN ACCESS SHARE MODE
#

# create the application schema and data in the pagila database, role pagila
grep -v "OWNER TO postgres" /usr/src/pagila/pagila-schema.sql > /tmp/pagila-schema.sql

psql -o /tmp/s.out -d ${PGCOPYDB_SOURCE_PGURI} -1 -f /tmp/pagila-schema.sql
psql -o /tmp/d.out -d ${PGCOPYDB_SOURCE_PGURI} -1 -f /usr/src/pagila/pagila-data.sql
psql -o /tmp/c.out -d ${PGCOPYDB_SOURCE_PGURI} -1 -f /usr/src/pgcopydb/countries.sql
psql -o /tmp/d.out -d ${PGCOPYDB_SOURCE_PGURI} -1 -f /usr/src/pgcopydb/ddl.sql

# take a snapshot using role pagila on source database
coproc ( pgcopydb snapshot --debug )

sleep 1

# copy the extensions separately, needs superuser (both on source and target)
pgcopydb list extensions --source ${PGCOPYDB_SOURCE_PGURI_SU}

# now get the extension versions requirements from the target server
e=/tmp/extensions.json
r=/tmp/requirements.json

# make sure to fetch the target list of extensions in a separate directory
TARGET_OPTS="--dir /tmp/target/pgcopydb"
TARGET_OPTS="${TARGET_OPTS} --source ${PGCOPYDB_TARGET_PGURI}"

pgcopydb list extensions --requirements --json ${TARGET_OPTS} > ${e}

jq 'map(select(.name == "postgis" or .name == "address_standardizer" or .name == "address_standardizer_data_us" or .name == "postgis_tiger_geocoder" or .name == "postgis_topology"))' < ${e} > ${r}

cat ${r}

pgcopydb copy extensions \
         --source ${PGCOPYDB_SOURCE_PGURI_SU} \
         --target ${PGCOPYDB_TARGET_PGURI_SU} \
         --requirements ${r} \
         --resume --debug

# now clone without superuser privileges (using role pagila on source and target)
pgcopydb clone --skip-extensions --restart

kill -TERM ${COPROC_PID}
wait ${COPROC_PID}

pgcopydb compare schema
pgcopydb compare data

pgcopydb list extensions --source ${PGCOPYDB_SOURCE_PGURI} --dir /tmp/check/source --debug
pgcopydb list extensions --source ${PGCOPYDB_TARGET_PGURI} --dir /tmp/check/target

#
# Test [exclude-extension] filter: copy extensions excluding intarray.
# Source has: intarray, postgis, hstore.  Target should get: postgis, hstore.
#

psql -a ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -a ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"
psql -a ${PGCOPYDB_TARGET_PGURI_SU} -c "CREATE SCHEMA foo"

pgcopydb copy extensions \
         --source ${PGCOPYDB_SOURCE_PGURI_SU} \
         --target ${PGCOPYDB_TARGET_PGURI_SU} \
         --filters /usr/src/pgcopydb/exclude-extension.ini \
         --dir /tmp/pgcopydb-exclude-ext \
         --restart --debug

extcount=$(psql -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT count(*) FROM pg_extension WHERE extname = 'intarray'" | tr -d ' \n')
test "${extcount}" = "0"

extcount=$(psql -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT count(*) FROM pg_extension WHERE extname IN ('postgis', 'hstore')" | tr -d ' \n')
test "${extcount}" = "2"

#
# Test [include-only-extension] filter: copy only hstore.
# Source has: intarray, postgis, hstore.  Target should get: hstore only.
#

psql -a ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -a ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"
psql -a ${PGCOPYDB_TARGET_PGURI_SU} -c "CREATE SCHEMA foo"

pgcopydb copy extensions \
         --source ${PGCOPYDB_SOURCE_PGURI_SU} \
         --target ${PGCOPYDB_TARGET_PGURI_SU} \
         --filters /usr/src/pgcopydb/include-only-extension.ini \
         --dir /tmp/pgcopydb-include-only-ext \
         --restart --debug

extcount=$(psql -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT count(*) FROM pg_extension WHERE extname = 'hstore'" | tr -d ' \n')
test "${extcount}" = "1"

extcount=$(psql -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT count(*) FROM pg_extension WHERE extname IN ('intarray', 'postgis')" | tr -d ' \n')
test "${extcount}" = "0"

#
# Test pgcopydb clone --requirements: verify that extensions land on the target
# and that the version-pinning code path in copydb_prepare_extensions_restore
# is exercised (issue #854).
#
# Source has intarray, postgis, hstore.  We generate the requirements from
# the source and pass them to clone.  pg_restore skips extensions; our hook
# creates them instead.  All three must exist on the target after clone.
#

psql -a ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -a ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"

# collect current extension versions from the source
pgcopydb list extensions --requirements --json \
         --source ${PGCOPYDB_SOURCE_PGURI_SU} \
         --dir /tmp/clone-reqs-src \
         > /tmp/clone-requirements.json

cat /tmp/clone-requirements.json

# full clone with version-pinned requirements; extensions must be created by
# copydb_prepare_extensions_restore, not by pg_restore
pgcopydb clone \
         --source ${PGCOPYDB_SOURCE_PGURI_SU} \
         --target ${PGCOPYDB_TARGET_PGURI_SU} \
         --requirements /tmp/clone-requirements.json \
         --dir /tmp/pgcopydb-clone-reqs \
         --restart --debug

# all three source extensions must be present on the target
extcount=$(psql -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT count(*) FROM pg_extension WHERE extname IN ('intarray', 'postgis', 'hstore')" | tr -d ' \n')
test "${extcount}" = "3"

# Extension member ACLs must not survive exclusion. Include quoted names,
# column privileges and overloaded functions, and retain unrelated grants.
psql -v ON_ERROR_STOP=1 ${PGCOPYDB_SOURCE_PGURI_SU} <<'EOF'
CREATE SCHEMA "extension acl";
CREATE VIEW "extension acl"."view "" name" AS SELECT 1 AS id;
ALTER EXTENSION intarray ADD VIEW "extension acl"."view "" name";
GRANT SELECT ON "extension acl"."view "" name" TO pagila;
GRANT SELECT (id) ON "extension acl"."view "" name" TO pagila;
CREATE FUNCTION "extension acl"."function "" name"(integer)
  RETURNS integer LANGUAGE sql AS 'SELECT $1';
CREATE FUNCTION "extension acl"."function "" name"(text)
  RETURNS text LANGUAGE sql AS 'SELECT $1';
ALTER EXTENSION intarray ADD FUNCTION "extension acl"."function "" name"(integer);
REVOKE ALL ON FUNCTION "extension acl"."function "" name"(integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION "extension acl"."function "" name"(integer) TO pagila;
REVOKE ALL ON FUNCTION "extension acl"."function "" name"(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION "extension acl"."function "" name"(text) TO pagila;
CREATE TABLE public.acl_control (id integer);
GRANT SELECT ON public.acl_control TO pagila;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO pagila;
REVOKE ALL ON FUNCTION foo.hstore(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION foo.hstore(text, text) TO pagila;
REVOKE ALL ON LANGUAGE plpgsql FROM PUBLIC;
GRANT USAGE ON LANGUAGE plpgsql TO pagila;
EOF

for mode in exclude include-only; do
    psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
    psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"

    pgcopydb clone \
        --source ${PGCOPYDB_SOURCE_PGURI_SU} \
        --target ${PGCOPYDB_TARGET_PGURI_SU} \
        --filters /usr/src/pgcopydb/${mode}-extension.ini \
        --dir /tmp/pgcopydb-acl-${mode} --restart --debug

    psql -v ON_ERROR_STOP=1 -At ${PGCOPYDB_TARGET_PGURI_SU} <<'EOF' | grep -qx 't|t|t|t|t|t'
SELECT NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'intarray'),
       EXISTS (SELECT FROM pg_extension WHERE extname = 'hstore'),
       has_table_privilege('pagila', 'public.acl_control', 'SELECT'),
       has_function_privilege('pagila', '"extension acl"."function "" name"(text)', 'EXECUTE'),
       has_function_privilege('pagila', 'foo.hstore(text,text)', 'EXECUTE'),
       EXISTS (SELECT FROM pg_default_acl
                WHERE defaclnamespace = 'public'::regnamespace
                  AND defaclacl::text LIKE '%pagila%');
EOF
    language_acl=$(psql -v ON_ERROR_STOP=1 -At ${PGCOPYDB_TARGET_PGURI_SU} \
        -c "SELECT COALESCE(lanacl::text LIKE '%pagila%', false) FROM pg_language WHERE lanname = 'plpgsql'")
    if [ "${mode}" = exclude ]; then
        test "${language_acl}" = t
    else
        test "${language_acl}" = f
    fi
done

psql -v ON_ERROR_STOP=1 ${PGCOPYDB_SOURCE_PGURI_SU} <<'EOF'
CREATE EXTENSION "ext space";
GRANT SELECT ON public."member space" TO pagila;
EOF
psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"
pgcopydb clone \
    --source ${PGCOPYDB_SOURCE_PGURI_SU} \
    --target ${PGCOPYDB_TARGET_PGURI_SU} \
    --filters /usr/src/pgcopydb/exclude-spaced-extension.ini \
    --dir /tmp/pgcopydb-acl-spaced --restart --debug
psql -v ON_ERROR_STOP=1 -At ${PGCOPYDB_TARGET_PGURI_SU} \
    -c "SELECT NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'ext space')" \
    | grep -qx t

psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"
if pgcopydb clone \
    --source ${PGCOPYDB_SOURCE_PGURI_SU} \
    --target ${PGCOPYDB_TARGET_PGURI_SU} \
    --filters /usr/src/pgcopydb/exclude-spaced-extension.ini \
    --not-consistent --dir /tmp/pgcopydb-acl-no-snapshot --restart \
    > /tmp/pgcopydb-acl-no-snapshot.log 2>&1; then
    echo "Expected extension filtering without a snapshot to fail"
    exit 1
fi
grep -q 'Extension filtering requires a shared source snapshot' \
    /tmp/pgcopydb-acl-no-snapshot.log

# pg_restore's text list does not quote schemas or owners. Do not remove an
# unrelated ACL when two different objects have the same displayed identity.
psql -v ON_ERROR_STOP=1 ${PGCOPYDB_SOURCE_PGURI_SU} <<'EOF'
CREATE ROLE "b TABLE y acl_collision_owner";
CREATE ROLE acl_collision_owner;
CREATE SCHEMA a;
CREATE SCHEMA "a TABLE x b";
CREATE VIEW a.x AS SELECT 1 AS id;
CREATE VIEW "a TABLE x b".y AS SELECT 1 AS id;
ALTER EXTENSION intarray ADD VIEW a.x;
ALTER VIEW a.x OWNER TO "b TABLE y acl_collision_owner";
ALTER VIEW "a TABLE x b".y OWNER TO acl_collision_owner;
GRANT SELECT ON a.x TO pagila;
GRANT SELECT ON "a TABLE x b".y TO pagila;
EOF

psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "DROP DATABASE pagila WITH (FORCE)"
psql -v ON_ERROR_STOP=1 ${POSTGRES_TARGET} -c "CREATE DATABASE pagila OWNER pagila"
if pgcopydb clone \
    --source ${PGCOPYDB_SOURCE_PGURI_SU} \
    --target ${PGCOPYDB_TARGET_PGURI_SU} \
    --filters /usr/src/pgcopydb/exclude-extension.ini \
    --dir /tmp/pgcopydb-acl-ambiguous --restart --debug \
    > /tmp/pgcopydb-acl-ambiguous.log 2>&1; then
    echo "Expected an ambiguous ACL identity to fail"
    exit 1
fi
grep -q 'Ambiguous pg_restore ACL identity' /tmp/pgcopydb-acl-ambiguous.log
