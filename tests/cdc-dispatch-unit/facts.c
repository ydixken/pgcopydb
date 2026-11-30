#include <stdio.h>
#include <stdlib.h>

#include "ld_stream.h"
#include "ld_facts.h"
#include "env_utils.h"
#include "file_utils.h"

static void
check(bool ok, const char *what)
{
	if (!ok)
	{
		printf("FAIL: %s\n", what);
		exit(1);
	}
}


static void
test_class(void)
{
	struct
	{
		TargetApplyFacts facts;
		bool full;
		RelationClass class;
		const char *label;
	}
	cases[] = {
		{
			{ 0 }, false, FACT_BARRIER, "missing target is a barrier"
		},
		{
			{ .relkind = 'm', .uncovered = true }, false, FACT_BARRIER,
			"matview precedes serial"
		},
		{
			{ .relkind = 'r', .replicaRule = true }, true, FACT_BARRIER,
			"rule precedes keyless"
		},
		{
			{ .relkind = 'r', .replicaTrigger = true, .uncovered = true }, true,
			FACT_BARRIER, "trigger precedes serial"
		},
		{
			{ .relkind = 'r', .uncovered = true }, true, FACT_SERIAL,
			"uncovered precedes keyless"
		},
		{
			{ .relkind = 'r' }, true, FACT_KEYLESS, "FULL without an immediate key"
		},
		{
			{ .relkind = 'r' }, false, FACT_KEYED, "ordinary keyed relation"
		}
	};
	for (int i = 0; i < sizeof(cases) / sizeof(cases[0]); i++)
	{
		check(facts_class(&cases[i].facts, cases[i].full) == cases[i].class,
			  cases[i].label);
	}
	puts("PASS: class");
}


static bool
test_legacy_seed(void *arg, uint32_t oid, uint64_t offset, bool uncertain)
{
	uint64_t *expected = arg;
	check(oid == 7 && offset == *expected && uncertain == (*expected != 0),
		  "an older distinct RELATION makes the legacy seed uncertain");
	*expected = UINT64_MAX;
	return true;
}


static void
test_compare(PGSQL *target)
{
	char dir[] = "/tmp/facts-XXXXXX";
	SpoolWriter writer = { 0 };
	SpoolRelationCursor cursor = { 0 };
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	char begin[46] = { [0] = 'w', [25] = 'B', [33] = 5, [45] = 1 };
	char frame[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\7" "facts\0" "inc\0" "d\0\1\1" "id\0\0\0\0\27\377\377\377\377";
	check(mkdtemp(dir) != NULL && spool_writer_open(&writer, dir, 7, 1, 0, 65536, 0) &&
		  spool_writer_message(&writer, begin, sizeof(begin)) &&
		  spool_writer_message(&writer, frame, sizeof(frame) - 1),
		  "write first RELATION");
	uint64_t second = SPOOL_RELATION_RECORD_SIZE(sizeof(frame) - 1 -
												 SPOOL_XLOGDATA_HEADER_SIZE);
	frame[SPOOL_XLOGDATA_HEADER_SIZE + 5 + sizeof("facts") + sizeof("inc")] = 'f';
	check(spool_writer_message(&writer, frame, sizeof(frame) - 1) &&
		  spool_sync(&writer.relationLog) && spool_relation_cursor_open(&cursor, dir) &&
		  cursor.count == 2, "read both RELATION records");
	spool_writer_close(&writer);
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", dir);
	check(catalog_init(&catalog) && facts_store(&catalog, 7, 0, FACT_KEYED, 5),
		  "store facts for the first record");
	check(facts_compare(&catalog, target, &cursor, 0),
		  "resume uses stored RELATION record");
	check(pgsql_execute(target,
						"create table facts.inc2 partition of facts.inc for values in (2)")
		  &&
		  facts_compare(&catalog, target, &cursor, 0),
		  "equivalent partition preserves facts");
	check(facts_store(&catalog, 7, second, FACT_SERIAL, 10) &&
		  facts_compare(&catalog, target, &cursor, 0),
		  "store the FULL definition before its barrier commits");
	check(pgsql_execute(target, "create unique index on facts.inc1(v)"),
		  "add target index");
	DatabaseCatalog readonly = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	strlcpy(readonly.dbfile, catalog.dbfile, sizeof(readonly.dbfile));
	check(catalog_open_readonly(&readonly) && sqlite3_db_readonly(readonly.db, "main") ==
		  1,
		  "open the facts catalog read-only");
	check(!facts_compare(&readonly, target, &cursor, 5),
		  "changed target class refuses resume");
	check(facts_compare(&readonly, target, &cursor, 10) && catalog_close(&readonly),
		  "saved watermark retires the superseded class");
	check(sentinel_setup(&catalog, 0, 0, false) &&
		  sentinel_update_replay_lsn_guarded(&catalog, 10),
		  "persist the replacement watermark");
	check(facts_store(&catalog, 7, second + 1, FACT_SERIAL, 15) &&
		  !facts_compare(&catalog, target, &cursor, 10),
		  "wrong stored record offset refuses resume");
	RelationClass class;
	check(!facts_lookup(&catalog, 7, 0, 0, &class) &&
		  facts_lookup(&catalog, 7, second, 0, &class) && class == FACT_SERIAL,
		  "prune only the superseded proof through the saved watermark");
	char legacySQL[BUFSIZE];
	for (uint64_t offset = 0; offset <= second; offset += second)
	{
		sformat(legacySQL, sizeof(legacySQL),
				"insert or replace into cdc_target_facts values(7,'serial',2,%" PRIu64 ")",
				offset);
		uint64_t expected = offset;
		check(catalog_execute(&catalog, legacySQL) &&
			  facts_restore(&catalog, &cursor, 0, 0, test_legacy_seed, &expected) &&
			  expected == UINT64_MAX, "seed the legacy relation proof");
	}
	spool_relation_cursor_close(&cursor);
	check(catalog_close(&catalog), "close facts catalog");
	(void) semaphore_finish(&catalog.sema);
}


int
main(int argc, char **argv)
{
	init_ps_buffer(argc, argv);
	test_class();
	PGSQL target = { 0 };
	char *uri = NULL;
	check(get_env_dup(PGCOPYDB_TARGET_PGURI, &uri) &&
		  pgsql_init(&target, uri, PGSQL_CONN_TARGET) && pgsql_begin(&target) &&
		  facts_check_version(&target), "connect to target");
	printf("Target PostgreSQL %s\n", target.pgversion);
	PGSQL old = { .pgversion_num = 110000, .pgversion = "11" };
	check(!facts_check_version(&old), "reject old target before reading catalog");

	const char *ddl[] = {
		"create schema facts",
		"set local search_path = facts, public",
		"create extension if not exists citext",
		"create table pt (id int, v int) partition by range (id)",
		"create table pt1 partition of pt for values from (1) to (2)",
		"create table pt2 partition of pt for values from (2) to (3)",
		"create function trg() returns trigger language plpgsql as 'begin return new; end'",
		"create trigger tr before insert on pt2 for each row execute function trg()",
		"alter table pt2 enable replica trigger tr",
		"create table pi (id int, v int) partition by list (id)",
		"create table pi1 partition of pi for values in (1)",
		"create unique index on pi1(v)",
		"create table ex (id int, r int4range, exclude using gist(r with &&))",
		"create table partial (id int)",
		"create unique index on partial(id) where id > 0",
		"create table expr (id int)",
		"create unique index on expr ((id+1))",
		"create table inc (id int, v int) partition by list(id)",
		"create table inc1 partition of inc for values in (1)",
		"create unique index on inc(id) include (v)",
		"create table def (id int primary key deferrable)",
		"create table ci (id citext primary key)",
		"create table ru (id int primary key)",
		"create rule rewrite as on update to ru do also notify changed",
		"alter table ru enable always rule rewrite",
		"create materialized view mv as select 1 as id",
		"create table narrowed (id timestamp(2) primary key)",
		"create table vp (id varchar primary key)",
		"create table parent (id int)",
		"create table child () inherits (parent)",
		"create table grandchild () inherits (child)",
		"create unique index on grandchild ((id+1))",
		"create collation casefold (provider=icu, locale='und-u-ks-level2', deterministic=false)",
		"create table nd (id text collate casefold primary key)",
		"create table di (id text collate casefold)",
		"create unique index on di(id collate \"C\")",
		"create table ni (id text collate casefold)",
		"create table building (id int, v int)",
		"create unique index constructing on building(v)",
		"update pg_catalog.pg_index set indisvalid=false where indexrelid='constructing'::regclass"
	};
	for (int i = 0; i < sizeof(ddl) / sizeof(ddl[0]); i++)
	{
		check(pgsql_execute(&target, ddl[i]), ddl[i]);
	}

	struct
	{
		const char *name;
		char identity;
		uint32_t type;
		RelationClass class;
		const char *label;
	}
	cases[] = {
		{ "pt", 'd', 23, FACT_BARRIER, "trigger on one partition is a barrier" },
		{ "pi", 'd', 23, FACT_SERIAL, "unique index on one partition serializes parent" },
		{ "parent", 'd', 23, FACT_SERIAL, "inheritance grandchildren count" },
		{ "ex", 'd', 23, FACT_SERIAL, "exclusion is serial" },
		{ "partial", 'd', 23, FACT_SERIAL, "partial index is uncovered" },
		{ "expr", 'd', 23, FACT_SERIAL, "expression is uncovered" },
		{ "inc", 'd', 23, FACT_KEYED, "ignore INCLUDE column" },
		{ "inc", 'f', 23, FACT_SERIAL, "FULL identity covers no index" },
		{ "def", 'f', 23, FACT_KEYLESS, "deferrable primary key under FULL is keyless" },
		{ "ci", 'd', 25, FACT_SERIAL, "citext target is uncovered" },
		{ "vp", 'd', 1700, FACT_SERIAL, "unlisted source type is uncovered" },
		{ "vp", 'd', 25, FACT_KEYED, "text and unbounded varchar keep equality" },
		{ "inc", 'd', 25, FACT_SERIAL, "text key can collapse on integer target" },
		{ "narrowed", 'd', 1114, FACT_SERIAL, "narrower target rounds timestamp" },
		{ "nd", 'd', 25, FACT_SERIAL, "nondeterministic collation is uncovered" },
		{ "di", 'd', 25, FACT_SERIAL, "column collation governs lookup with C index" },
		{ "ni", 'd', 25, FACT_SERIAL,
		  "column collation governs lookup without an index" },
		{ "building", 'd', 23, FACT_SERIAL,
		  "ready invalid unique index can enforce uniqueness" },
		{ "ru", 'd', 23, FACT_BARRIER, "always rule is a barrier" },
		{ "mv", 'd', 23, FACT_BARRIER, "matview SELECT rule is ignored" },
		{ "absent", 'd', 23, FACT_BARRIER, "absent target is a barrier" }
	};

	PgoutputRelationCache rel = { .nspname = "facts", .natts = 1 };
	PgoutputAttrCache attr = { .attname = "id", .isReplicaIdentity = true, .typmod = -1 };
	HASH_ADD_INT(rel.attrs, colIndex, &attr);
	for (int i = 0; i < sizeof(cases) / sizeof(cases[0]); i++)
	{
		TargetApplyFacts facts = { 0 };
		strlcpy(rel.relname, cases[i].name, sizeof(rel.relname));
		rel.replicaIdentity = cases[i].identity;
		attr.typeOID = cases[i].type;
		check(facts_read(&target, &rel, &facts), "read target facts");
		check(facts_class(&facts, rel.replicaIdentity == 'f') == cases[i].class,
			  cases[i].label);
		if (streq(rel.relname, "mv"))
		{
			check(!facts.replicaRule, "ignore SELECT rule");
		}
		facts_log(&rel, &facts);
	}
	HASH_DEL(rel.attrs, &attr);
	test_compare(&target);
	check(pgsql_rollback(&target), "roll back target fixtures");
	puts("PASS: facts");
	return 0;
}
