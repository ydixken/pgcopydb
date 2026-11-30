#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include "env_utils.h"
#include "file_utils.h"
#include "ld_service.h"
#include "ld_stream.h"
#include "signals.h"


typedef enum SupervisorCase
{
	CHECKPOINT_FAILURE = 1,
	BOOTSTRAP_HELD,
	RECEIVE_FAILURE,
	RESUME_ACCEPTED,
	RESUME_REFUSED
} SupervisorCase;

static char origin0[] = "dispatch_supervisor";
static char origin1[] = "dispatch_supervisor_w1";
static int reportFD;
static SupervisorCase scenario;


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
wait_shared(const uint64_t *field, uint64_t value)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		if (shared_load(field) == value)
		{
			return true;
		}
		pg_usleep(10000L);
	}
	return false;
}


static bool
wait_replay(DatabaseCatalog *catalog, uint64_t value)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		CopyDBSentinel sentinel = { 0 };
		if (!sentinel_get(catalog, &sentinel))
		{
			return false;
		}
		if (sentinel.replay_lsn == value)
		{
			return true;
		}
		pg_usleep(10000L);
	}
	return false;
}


static void
write_spool(const char *dirname)
{
	SpoolWriter spool = { 0 };
	const char begin[46] = { 'w', [25] = 'B', [33] = 2, [45] = 1 };
	const char relation[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\7" "public\0" "dispatch_supervisor\0" "d\0\1\1"
													   "id\0\0\0\0\31\377\377\377\377";
	const char insert[] = {
		'w', [25] = 'I', 0, 0, 0, 7, 'N', 0, 1, 't', 0, 0, 0, 1, 'a'
	};
	const char commit[51] = { 'w', [8] = 3, [25] = 'C', [34] = 2, [42] = 3 };
	check(spool_writer_open(&spool, dirname, 7, 1, 0, 0, 0) &&
		  spool_writer_message(&spool, begin, sizeof(begin)) &&
		  spool_writer_message(&spool, relation, sizeof(relation) - 1) &&
		  spool_writer_message(&spool, insert, sizeof(insert)) &&
		  spool_writer_message(&spool, commit, sizeof(commit)) &&
		  spool_writer_flush(&spool), "sync the supervisor fixture spool");
	spool_writer_close(&spool);
}


#if defined(__linux__)
static bool
read_proc(const char *path, char *buf, size_t size)
{
	int fd = open(path, O_RDONLY);
	if (fd < 0)
	{
		return false;
	}
	ssize_t bytes = read(fd, buf, size - 1);
	(void) close(fd);
	if (bytes < 0)
	{
		return false;
	}
	buf[bytes] = '\0';
	return true;
}


static bool
pause_sibling(void)
{
	pid_t supervisor = getppid();
	char path[MAXPGPATH];
	char children[BUFSIZE];
	sformat(path, sizeof(path), "/proc/%d/task/%d/children", supervisor, supervisor);
	if (!read_proc(path, children, sizeof(children)))
	{
		return false;
	}
	char *next = children;
	char *end = NULL;
	pid_t child;
	do {
		child = (pid_t) strtol(next, &end, 10);
		if (next == end)
		{
			return false;
		}
		next = end;
	} while (child <= 0 || child == getpid() || getpgid(child) != getpgrp());
	if (kill(child, SIGSTOP) != 0)
	{
		return false;
	}

	sformat(path, sizeof(path), "/proc/%d/status", child);
	char status[BUFSIZE];
	for (int attempt = 0; attempt < 100; attempt++)
	{
		if (read_proc(path, status, sizeof(status)) && strstr(status, "\nState:\tT") !=
			NULL)
		{
			return true;
		}
		pg_usleep(10000L);
	}
	return false;
}


#endif


/* The receiver supplies one durable transaction and controls when the peer origin is released. */
static bool
receive_fixture(StreamSpecs *specs)
{
	char event = scenario;
	if (scenario == RESUME_ACCEPTED || scenario == RESUME_REFUSED)
	{
		CopyDBSentinel sentinel = { 0 };
		check(scenario == RESUME_REFUSED ||
			  (sentinel_get(specs->sourceDB, &sentinel) && sentinel.apply &&
			   shared_load(&specs->shared->go) == 1 &&
			   shared_load(&specs->shared->lowWaterMark) == 3),
			  "enter resumed receive after apply and checkpoint verification");
		check(write(reportFD, &event, 1) == 1, "report entry into resumed receive");
		return false;
	}

	(void) set_signal_handlers(false);
	FollowShared *shared = specs->shared;
	DatabaseCatalog *catalog = specs->sourceDB;
	PGSQL blocker = { 0 };
	CopyDBSentinel sentinel = { 0 };
	check(pgsql_init(&blocker, specs->connStrings->target_pguri, PGSQL_CONN_TARGET),
		  "initialize the origin blocker");
	blocker.connectionStatementType = PGSQL_CONNECTION_MULTI_STATEMENT;
	check(pgsql_replication_origin_session_setup(&blocker, origin1),
		  "hold the second origin until the first worker is ready");

	shared_store(&shared->durableSeq, 1);
	shared_store(&shared->receiveReady, 1);
	check(sentinel_get(catalog, &sentinel) && !sentinel.apply &&
		  shared_load(&shared->workers[0].progress) == 0 &&
		  shared_load(&shared->go) == 0 && sentinel_update_apply(catalog, true),
		  "start receive before allowing apply");
	check(wait_shared(&shared->workers[0].progress, 1) &&
		  shared_load(&shared->workers[1].progress) == 0 &&
		  shared_load(&shared->go) == 0 && shared_load(&shared->assignedSeq) == 0 &&
		  sentinel_get(catalog, &sentinel) && sentinel.replay_lsn == 0,
		  "wait for every origin before storing W or dispatching");
	pgsql_finish(&blocker);

	if (scenario != RECEIVE_FAILURE)
	{
		check(wait_shared(&shared->stop, 1) &&
			  shared_load(&shared->workers[1].progress) == 1 &&
			  shared_load(&shared->go) == 0 && shared_load(&shared->lowWaterMark) == 0 &&
			  shared_load(&shared->assignedSeq) == 0,
			  "keep go and W unpublished without a stored first checkpoint");
	}
	else
	{
		check(wait_shared(&shared->go, 1) &&
			  sentinel_get(catalog, &sentinel) && sentinel.replay_lsn >= 1 &&
			  shared_load(&shared->lowWaterMark) >= 1,
			  "open go with a stored and published initial W");
		check(wait_shared(&shared->lowWaterMark, 3) && wait_replay(catalog, 3),
			  "publish and store W after a worker acknowledges its commit");
#if defined(__linux__)
		check(pause_sibling(), "pause a follow child before the receiver fails");
#endif
	}

	check(write(reportFD, &event, 1) == 1, "report the intended receiver exit");
	return false;
}


static bool
wait_supervisor(pid_t supervisor)
{
	int status = 0;
	for (int attempt = 0; attempt < 1500; attempt++)
	{
		if (waitpid(supervisor, &status, WNOHANG) == supervisor)
		{
			return WIFEXITED(status) && WEXITSTATUS(status) == 2;
		}
		pg_usleep(10000L);
	}
	(void) kill(-supervisor, SIGKILL);
	(void) waitpid(supervisor, NULL, 0);
	return false;
}


static int
pick_port(const char *host)
{
	IPCConn listener = { .fd = -1 };
	struct sockaddr_in address = { 0 };
	socklen_t size = sizeof(address);
	check(ld_ipc_tcp_listen(&listener, host, 0) &&
		  getsockname(listener.fd, (struct sockaddr *) &address, &size) == 0 &&
		  address.sin_port != 0, "pick a temporary loopback coordinator port");
	ld_ipc_close(&listener);
	return ntohs(address.sin_port);
}


static bool
enable_resume_apply(const StreamSpecs *specs, int report)
{
	IPCConn probe = { .fd = -1 };
	for (int attempt = 0; attempt < 300; attempt++)
	{
		if (ld_ipc_tcp_connect(&probe, specs->coordHost, specs->coordPort))
		{
			break;
		}
		pg_usleep(10000L);
	}
	if (probe.fd < 0)
	{
		return false;
	}
	ld_ipc_close(&probe);
	ServiceEndpoint service = ld_service_endpoint(specs->coordHost, specs->coordPort);
	IPCMessage request = { 0 };
	IPCMessage response = { 0 };
	CopyDBSentinel sentinel = { 0 };
	IPC_INIT_MESSAGE(request, IPC_MSG_QUERY_SENTINEL);
	if (!ld_service_send_command(service, &request, &response) ||
		response.type != IPC_MSG_SENTINEL_REPLY || response.payload_len !=
		sizeof(sentinel))
	{
		return false;
	}
	memcpy(&sentinel, response.payload, sizeof(sentinel)); /* IGNORE-BANNED */
	char event = 0;
	if (sentinel.apply || sentinel.replay_lsn != 3 || read(report, &event, 1) >= 0 ||
		(errno != EAGAIN && errno != EWOULDBLOCK))
	{
		return false;
	}
	IPC_INIT_MESSAGE(request, IPC_MSG_SET_APPLY);
	request.payload[0] = 1;
	request.payload_len = sizeof(IPCPayloadSetApply);
	return ld_service_send_command(service, &request, &response) &&
		   response.type == IPC_MSG_ACK_CONFIRMED;
}


static void
test_supervisor(ConnStrings *connections, PGSQL *target, SupervisorCase testCase)
{
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	bool resume = testCase == RESUME_ACCEPTED || testCase == RESUME_REFUSED;
	bool refuse = testCase == RESUME_REFUSED;
	bool exported = testCase == RECEIVE_FAILURE;
	CopyDataSpec copy = {
		.walWorkers = 2, .followMode = FOLLOW_MODE_PERFORMANCE, .resume = resume ||
																		  exported,
		.sourceSnapshot.exportedCreateSlotSnapshot = exported
	};
	uint64_t endpos = testCase == BOOTSTRAP_HELD ? 1 : 0;
	uint64_t replay = testCase == RECEIVE_FAILURE || resume ? 3 : 0;
	StreamSpecs specs = {
		.sourceDB = &catalog, .connStrings = connections, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .mode = STREAM_MODE_CATCHUP,
		.origin = "dispatch_supervisor", .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.paths.dir = "/tmp/dispatch-supervisor-XXXXXX", .startpos = 1,
		.endpos = refuse ? 4 : endpos, .resume = copy.resume,
		.prefetch = { .name = "receive", .command = receive_fixture }
	};
	check(mkdtemp(specs.paths.dir) != NULL, "create supervisor fixture directory");
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) && sentinel_setup(&catalog, 1, endpos, false) &&
		  catalog_write_wal_workers(&catalog, 2, "performance", NULL, 0),
		  "initialize the supervisor sentinel and layout");
	if (resume)
	{
		FollowCheckpoint initial = { .lowWaterMark = 1, .required = { 1, 1 } };
		FollowCheckpoint checkpoint = {
			.lowWaterMark = replay, .required = { 3, refuse ? 2 : 1 }
		};
		bool stored = false;
		check(sentinel_store_checkpoint(&catalog, 2, &initial, &stored) && stored &&
			  sentinel_store_checkpoint(&catalog, 2, &checkpoint, &stored) && stored &&
			  sentinel_update_apply(&catalog, refuse), "prepare the resume checkpoint");
	}
	if (testCase == RESUME_ACCEPTED)
	{
		strlcpy(specs.coordHost, "127.0.0.1", sizeof(specs.coordHost));
		specs.coordPort = pick_port(specs.coordHost);
	}
	char *guard = testCase == CHECKPOINT_FAILURE
				  ? "when old.replay_lsn != new.replay_lsn"
				  : "when old.replay_lsn = '0/0' and new.replay_lsn != '0/1'";
	char trigger[BUFSIZE];
	sformat(trigger, sizeof(trigger),
			"create trigger check_initial_w before update of replay_lsn on sentinel %s "
			"begin select raise(abort, 'unexpected first checkpoint'); end", guard);
	check(catalog_execute(&catalog, trigger) && catalog_close(&catalog),
		  "install the first checkpoint guard");
	write_spool(specs.paths.dir);
	char *before = NULL;
	long beforeSize = 0;
	if (refuse)
	{
		check(read_file(catalog.dbfile, &before, &beforeSize) && beforeSize > 0,
			  "read the catalog before asymmetric resume");
	}

	int report[2];
	check(pipe(report) == 0 && fcntl(report[0], F_SETFL, O_NONBLOCK) == 0,
		  "create the bounded receiver report pipe");
	reportFD = report[1];
	scenario = testCase;
	alarm(0);
	pid_t supervisor = fork();
	check(supervisor >= 0, "fork the supervisor entry point");
	if (supervisor == 0)
	{
		(void) close(report[0]);
		if (setpgid(0, 0) != 0)
		{
			_exit(3);
		}
		_exit(follow_supervise_single_slot(&copy, &specs) ? 0 : 2);
	}
	(void) setpgid(supervisor, supervisor);
	(void) close(report[1]);
	bool enabled = testCase != RESUME_ACCEPTED || enable_resume_apply(&specs, report[0]);
	if (!enabled)
	{
		(void) kill(-supervisor, SIGKILL);
	}
	bool failed = wait_supervisor(supervisor);
	bool reaped = kill(-supervisor, 0) != 0 && errno == ESRCH;
	if (!reaped)
	{
		(void) kill(-supervisor, SIGKILL);
	}
	alarm(15);
	check(enabled, "serve SET_APPLY over TCP while valid resumed receive remains held");
	check(failed && reaped, "return an error and reap every follow process");
	char event = 0;
	ssize_t reported = read(report[0], &event, 1);
	check(refuse ? reported == 0 : reported == 1 && event == testCase,
		  "reach receive only when the startup checks allow it");
	(void) close(report[0]);
	if (refuse)
	{
		char *after = NULL;
		long afterSize = 0;
		check(read_file(catalog.dbfile, &after, &afterSize) && afterSize == beforeSize &&
			  memcmp(before, after, beforeSize) == 0,
			  "refuse an asymmetric restore before writing the catalog");
		free(before);
		free(after);
	}

	CopyDBSentinel sentinel = { 0 };
	PipelineStateEntry apply = { 0 };
	check(catalog_open(&catalog) && sentinel_get(&catalog, &sentinel) &&
		  sentinel.replay_lsn == replay && sentinel.endpos == endpos &&
		  pipeline_state_get(&catalog, "apply", &apply) && !streq(apply.run_state,
																  "done") &&
		  catalog_close(&catalog), "keep the last checkpoint and leave no done marker");
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(specs.paths.dir, true), "remove the supervisor fixture directory");

	SingleValueResultContext result = { .resultType = PGSQL_RESULT_BOOL };
	const char *params[] = { replay == 0 ? "" : "a" };
	check(pgsql_execute_with_params(target,
									"select coalesce(string_agg(id, ''), '') = $1 "
									"from public.dispatch_supervisor",
									1, NULL, params, &result, &parseSingleValueResult) &&
		  result.parsedOk && result.boolVal,
		  "commit the fixture only when the initial checkpoint succeeds");
}


int
main(int argc, char **argv)
{
	init_ps_buffer(argc, argv);
	alarm(15);
	ConnStrings connections = { 0 };
	PGSQL target = { 0 };
	check(get_env_dup(PGCOPYDB_TARGET_PGURI, &connections.target_pguri) &&
		  pgsql_init(&target, connections.target_pguri, PGSQL_CONN_TARGET) &&
		  pgsql_execute(&target,
						"create table public.dispatch_supervisor(id text primary key)") &&
		  pgsql_replication_origin_create(&target, origin0) &&
		  pgsql_replication_origin_create(&target, origin1) &&
		  pgsql_replication_origin_advance(&target, origin0, "0/1") &&
		  pgsql_replication_origin_advance(&target, origin1, "0/1"),
		  "create supervisor target fixture");
	test_supervisor(&connections, &target, CHECKPOINT_FAILURE);
	test_supervisor(&connections, &target, BOOTSTRAP_HELD);
	test_supervisor(&connections, &target, RECEIVE_FAILURE);
	uint64_t progress0 = 0;
	uint64_t progress1 = 0;
	check(pgsql_replication_origin_progress(&target, origin0, true, &progress0) &&
		  pgsql_replication_origin_progress(&target, origin1, true, &progress1) &&
		  progress0 == 3 && progress1 == 1,
		  "settle the live origins for both resume cases");
	test_supervisor(&connections, &target, RESUME_ACCEPTED);
	test_supervisor(&connections, &target, RESUME_REFUSED);
	check(pgsql_replication_origin_drop(&target, origin0) &&
		  pgsql_replication_origin_drop(&target, origin1) &&
		  pgsql_execute(&target, "drop table public.dispatch_supervisor"),
		  "remove supervisor target fixture");
	free(connections.target_pguri);
	puts("PASS: supervisor integration");
	return EXIT_SUCCESS;
}
