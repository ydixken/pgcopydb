#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include "env_utils.h"
#include "file_utils.h"
#include "ld_stream.h"


static void
check(bool ok, const char *what)
{
	if (!ok)
	{
		printf("FAIL: %s\n", what);
		exit(EXIT_FAILURE);
	}
}


static bool
reuse_slot(CopyDataSpec *copy, StreamSpecs *specs)
{
	return copydb_create_logical_replication_slot(copy,
												  copy->connStrings.logrep_pguri,
												  &specs->slot, specs->paths.dir, 0);
}


int
main(int argc, char **argv)
{
	init_ps_buffer(argc, argv);
	alarm(15);
	CopyDataSpec copy = {
		.walWorkers = 2, .followMode = FOLLOW_MODE_PERFORMANCE, .resume = true
	};
	DatabaseCatalog *catalog = &copy.catalogs.source;
	StreamSpecs specs = {
		.sourceDB = catalog, .connStrings = &copy.connStrings, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .resume = true,
		.origin = "dispatch_topology", .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.slot.slotName = "dispatch_topology",
		.paths.dir = "/tmp/dispatch-topology-XXXXXX"
	};
	PGSQL pg = { 0 };
	LogicalStreamClient stream = { 0 };
	check(get_env_dup(PGCOPYDB_TARGET_PGURI, &copy.connStrings.target_pguri) &&
		  mkdtemp(specs.paths.dir) != NULL,
		  "initialize the topology fixture");
	copy.connStrings.source_pguri = copy.connStrings.target_pguri;
	check(pgsql_init(&pg, copy.connStrings.source_pguri, PGSQL_CONN_SOURCE) &&
		  buildReplicationURI(copy.connStrings.source_pguri,
							  &copy.connStrings.logrep_pguri) &&
		  pgsql_init_stream(&stream, copy.connStrings.logrep_pguri, specs.paths.dir,
							specs.slot.plugin, specs.slot.slotName, 0, 0) &&
		  pgsql_create_logical_replication_slot(&stream, &specs.slot),
		  "create one pgoutput slot");
	pgsql_finish(&stream.pgsql);
	catalog->type = DATABASE_CATALOG_TYPE_SOURCE;
	sformat(catalog->dbfile, sizeof(catalog->dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(catalog) &&
		  catalog_write_wal_workers(catalog, 2, "performance", NULL, 0) &&
		  catalog_write_replication_slot(catalog, &specs.slot),
		  "record the single-slot setup");

	copy.sourceSnapshot.exportedCreateSlotSnapshot = true;
	copy.sourceSnapshot.stream.system = stream.system;
	check(stream_setup_databases(&copy, &specs),
		  "initialize the sentinel and origins after a fresh slot on resume");
	uint32_t wrongOrigin = 0;
	strlcpy(specs.origin, "dispatch_other", sizeof(specs.origin));
	check(!stream_setup_databases(&copy, &specs) &&
		  pgsql_replication_origin_oid(&pg, specs.origin, &wrongOrigin) &&
		  wrongOrigin == 0,
		  "refuse a different origin before touching it");
	strlcpy(specs.origin, "dispatch_topology", sizeof(specs.origin));
	copy.sourceSnapshot.exportedCreateSlotSnapshot = false;
	copy.walWorkers = 3;
	check(!reuse_slot(&copy, &specs), "resume refuses a changed WAL worker count");
	copy.walWorkers = 2;
	check(reuse_slot(&copy, &specs), "reuse one existing slot with two WAL workers");
	check(stream_setup_databases(&copy, &specs),
		  "reuse the retained sentinel and origins");
	CopyDBOptions options = {
		.slot = specs.slot, .connStrings = copy.connStrings, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .resume = true
	};
	copy.cfPaths.cdc = specs.paths;
	strlcpy(options.origin, specs.origin, sizeof(options.origin));
	check(catalog_close(catalog) && follow_check_setup(&copy, &options, true),
		  "prove the retained slot, sentinel and settled origins before setup");
	uint64_t confirmed = 0;
	check(pgsql_execute(&pg, "create table dispatch_topology_wal(id int); "
							 "drop table dispatch_topology_wal") &&
		  pgsql_execute(&pg, "select pg_replication_slot_advance("
							 "'dispatch_topology', pg_current_wal_lsn())") &&
		  pgsql_replication_slot_inactive_lsn(&pg, specs.slot.slotName, &confirmed) &&
		  confirmed > specs.slot.lsn, "advance the test slot across a quiet interval");
	check(!follow_check_setup(&copy, &options, true),
		  "refuse an advanced source slot without a retained spool header");
	SpoolWriter writer = { 0 };
	SpoolHeader header = {
		.firstSeq = SPOOL_FIRST_SEQ, .systemId = stream.system.identifier,
		.timeline = stream.system.timeline
	};
	check(spool_writer_create(&writer, specs.paths.dir, &header, 0),
		  "retain a valid spool header with zero transactions");
	spool_writer_close(&writer);
	check(follow_check_setup(&copy, &options, true),
		  "accept the quiet source interval with a valid spool header");

	char workerOrigin[] = "dispatch_topology_w1";
	uint32_t originOid = 0;
	check(pgsql_replication_origin_oid(&pg, workerOrigin, &originOid) && originOid != 0 &&
		  pgsql_replication_origin_drop(&pg, workerOrigin),
		  "remove one existing worker origin");
	check(!follow_check_setup(&copy, &options, true),
		  "public follow preflight refuses a missing retained origin");
	check(catalog_open(catalog), "open the catalog for successful topology checks");
	bool setupOK = stream_setup_databases(&copy, &specs);
	check(pgsql_replication_origin_oid(&pg, workerOrigin, &originOid) &&
		  originOid == 0 && !setupOK,
		  "refuse a missing retained origin without creating it");

	copy.walWorkers = 1;
	check(catalog_write_wal_workers(catalog, 1, "performance", NULL, 0) &&
		  reuse_slot(&copy, &specs) && pgsql_drop_replication_slot(&pg,
																   specs.slot.slotName),
		  "reuse and then remove the base slot of a one-worker performance setup");
	check(!reuse_slot(&copy, &specs), "refuse a missing base slot with one WAL worker");

	check(pgsql_replication_origin_drop(&pg, specs.origin) &&
		  catalog_close(catalog), "close the topology fixture");
	pgsql_finish(&pg);
	(void) semaphore_finish(&catalog->sema);
	check(rmtree(specs.paths.dir, true), "remove the topology fixture directory");
	puts("PASS: single-slot topology");
	return EXIT_SUCCESS;
}
