#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__linux__)
#include <sys/prctl.h>
#endif

#include "postgres_fe.h"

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


static void
write_fixture(const char *dirname)
{
	SpoolWriter spool = { 0 };
	check(spool_writer_open(&spool, dirname, 7, 1, 0, SPOOL_HEADER_SIZE, 0),
		  "open worker spool");
	const char relation[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\7" "public\0" "dispatch_worker\0" "d\0\1\1"
												   "id\0\0\0\0\31\377\377\377\377";
	SpoolAssignmentRecord records[] = {
		{ .seq = 1, .endLSN = 3 },
		{ .seq = 2, .endLSN = 5, .worker = 1 },
		{ .seq = 3, .endLSN = 7, .waitCount = 1,
		  .waits = {
			  { .worker = 1, .endLSN = 5 }
		  }
		},
		{ .seq = 4, .endLSN = 9 }
	};
	char bytes[4 * SPOOL_ASSIGNMENT_RECORD_MAX];
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/0000000000000001.asg", dirname);
	size_t size = 0;
	for (unsigned int i = 0; i < sizeof(records) / sizeof(records[0]); i++)
	{
		uint64_t end = records[i].endLSN;
		char begin[46] = { 'w', [25] = 'B', [33] = end - 1, [45] = records[i].seq };
		char change[] = {
			'w', [25] = 'I', 0, 0, 0, 7, 'N', 0, 1, 't', 0, 0, 0, 1,
			'a' + i
		};
		char commit[51] = { 'w', [8] = end, [25] = 'C', [34] = end - 1, [42] = end };
		check(spool_writer_message(&spool, begin, sizeof(begin)) &&
			  (i != 0 || spool_writer_message(&spool, relation, sizeof(relation) - 1)) &&
			  spool_writer_message(&spool, change, sizeof(change)) &&
			  spool_writer_message(&spool, commit, sizeof(commit)), "write worker WAL");
		size_t length = spool_assignment_encode(&records[i], bytes + size);
		check(length > 0, "encode worker assignment");
		size += length;
		if (i == 0)
		{
			check(spool_writer_flush(&spool) && spool_writer_rotate(&spool) &&
				  write_file(bytes, size, path), "write the first worker spool segment");
			sformat(path, sizeof(path), "%s/0000000000000002.asg", dirname);
			size = 0;
		}
	}
	check(spool_writer_flush(&spool), "flush worker spool");
	spool_writer_close(&spool);
	check(write_file(bytes, size, path), "write worker assignment log");
}


static bool
has_rows(PGSQL *target, const char *rows)
{
	const char *params[] = { rows };
	SingleValueResultContext result = { .resultType = PGSQL_RESULT_BOOL };
	return pgsql_execute_with_params(target,
									 "select coalesce(string_agg(id, '' order by id), '') = $1 "
									 "from public.dispatch_worker",
									 1, NULL, params, &result, &parseSingleValueResult) &&
		   result.parsedOk && result.boolVal;
}


static bool
wait_for_value(const uint64_t *field, uint64_t value)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		uint64_t current = shared_load(field);
		if (current >= value)
		{
			return current == value;
		}
		pg_usleep(10000L);
	}
	return false;
}


static pid_t
start_worker(StreamSpecs *specs, unsigned int workerIndex, const char *origin)
{
	pid_t parent = getpid();
	pid_t child = fork();
	check(child >= 0, "fork apply worker");
	if (child == 0)
	{
#if defined(__linux__)
		if (prctl(PR_SET_PDEATHSIG, SIGQUIT) != 0)
		{
			_exit(3);
		}
#endif
		_exit(stream_apply_worker(specs, workerIndex, origin, parent) ? 0 : 2);
	}
	return child;
}


static bool
worker_exits(pid_t child, int code)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		int status = 0;
		pid_t exited = waitpid(child, &status, WNOHANG);
		if (exited != 0)
		{
			return exited == child && WIFEXITED(status) && WEXITSTATUS(status) == code;
		}
		pg_usleep(10000L);
	}
	(void) kill(child, SIGKILL);
	(void) waitpid(child, NULL, 0);
	return false;
}


static void
stop_worker(FollowShared *shared, pid_t child)
{
	shared_store(&shared->stop, 1);
	check(worker_exits(child, 0), "stop apply worker cleanly");
}


int
main(int argc, char **argv)
{
	init_ps_buffer(argc, argv);
	alarm(30);
	ConnStrings connStrings = { 0 };
	PGSQL target = { 0 };
	check(get_env_dup(PGCOPYDB_TARGET_PGURI, &connStrings.target_pguri) &&
		  pgsql_init(&target, connStrings.target_pguri, PGSQL_CONN_TARGET) &&
		  pgsql_execute(&target,
						"create table public.dispatch_worker(id text primary key)") &&
		  pgsql_replication_origin_create(&target, "dispatch_worker_0") &&
		  pgsql_replication_origin_advance(&target, "dispatch_worker_0", "0/1") &&
		  pgsql_replication_origin_create(&target, "dispatch_worker_1") &&
		  pgsql_replication_origin_advance(&target, "dispatch_worker_1", "0/2"),
		  "create worker target fixture");
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	StreamSpecs specs = {
		.sourceDB = &catalog, .connStrings = &connStrings, .walWorkers = 2,
		.shared = shared_create(), .followMode = FOLLOW_MODE_PERFORMANCE,
		.paths.dir = "/tmp/dispatch-worker-XXXXXX"
	};
	FollowShared *shared = specs.shared;
	check(shared != NULL && mkdtemp(specs.paths.dir) != NULL,
		  "create worker spool directory and shared area");
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) && catalog_close(&catalog),
		  "prepare worker source catalog");
	write_fixture(specs.paths.dir);
	shared_store(&shared->lowWaterMark, 1);
	shared_store(&shared->durableSeq, 4);
	shared_store(&shared->assignedSeq, 4);
	shared_store(&shared->cut, 7);
	FollowWorkerProgress *worker = &shared->workers[0];
	FollowWorkerProgress *peer = &shared->workers[1];

	pid_t child = start_worker(&specs, 0, "dispatch_worker_0");
	check(wait_for_value(&worker->progress, 1) && has_rows(&target, ""),
		  "publish the owned origin before go");
	shared_store(&shared->go, 1);
	uint64_t origin = 0;
	check(wait_for_value(&peer->want, 5) && shared_load(&worker->progress) == 3 &&
		  pgsql_replication_origin_progress(&target, "dispatch_worker_0", true,
											&origin) &&
		  origin == 3 && has_rows(&target, "a"),
		  "commit before waiting on peer progress");
	shared_store(&shared->holdGeneration, 1);
	check(wait_for_value(&worker->holdGeneration, 1) && shared_publish(peer, 5) &&
		  has_rows(&target, "a"), "acknowledge hold while waiting on a peer");
	shared_store(&shared->holdGeneration, 0);
	check(wait_for_value(&worker->progress, 7), "advance to the cut after hold and wait");
	stop_worker(shared, child);
	check(has_rows(&target, "ac"), "skip peer assignments and park above the cut");

	shared_store(&shared->go, 0);
	shared_store(&shared->cut, 0);
	shared_store(&shared->stop, 0);
	shared_store(&worker->progress, 0);
	shared_store(&peer->progress, 0);
	shared_store(&peer->want, 0);
	child = start_worker(&specs, 0, "dispatch_worker_0");
	check(wait_for_value(&worker->progress, 7), "restart from the flushed owned origin");
	shared_store(&shared->go, 1);
	check(wait_for_value(&worker->progress, 9) && shared_load(&peer->want) == 0,
		  "skip flushed assignments before checking their waits");
	stop_worker(shared, child);
	check(has_rows(&target, "acd") &&
		  pgsql_replication_origin_progress(&target, "dispatch_worker_0", true,
											&origin) &&
		  origin == 9 &&
		  pgsql_replication_origin_progress(&target, "dispatch_worker_1", true,
											&origin) &&
		  origin == 2, "apply through the owned origin only");

	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/0000000000000001.idx", specs.paths.dir);
	check(unlink(path) == 0, "remove the first worker index above the watermark");
	sformat(path, sizeof(path), "%s/0000000000000001.seg", specs.paths.dir);
	check(unlink(path) == 0, "remove the first worker segment above the watermark");
	shared_store(&shared->stop, 0);
	child = start_worker(&specs, 1, "dispatch_worker_1");
	bool refused = worker_exits(child, 2);
	check(has_rows(&target, "acd") &&
		  pgsql_replication_origin_progress(&target, "dispatch_worker_1", true,
											&origin) &&
		  origin == 2 && shared_load(&peer->progress) == 2 && refused,
		  "refuse a spool missing transactions above the watermark");

	check(pgsql_replication_origin_drop(&target, "dispatch_worker_0") &&
		  pgsql_replication_origin_drop(&target, "dispatch_worker_1") &&
		  pgsql_execute(&target, "drop table public.dispatch_worker"),
		  "remove worker target fixture");
	(void) semaphore_finish(&catalog.sema);
	check(shared_destroy(shared) && rmtree(specs.paths.dir, true), "remove worker spool");
	free(connStrings.target_pguri);
	puts("PASS: worker integration");
	return EXIT_SUCCESS;
}
