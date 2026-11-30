#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include "env_utils.h"
#include "file_utils.h"
#include "ld_dispatch.h"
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

typedef enum CutCase
{
	QUIET_CUT,
	LOWERED_CUT,
	MARKER_FAILURE,
	GAP_RESTART,
	FINISH_RESTART
} CutCase;

static char origin0[] = "dispatch_supervisor";
static char origin1[] = "dispatch_supervisor_w1";
static int reportFD;
static int finishGateFD;
static SupervisorCase scenario;
static uint64_t gapDurable;
static bool interruptReceive;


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
wait_hold(const FollowShared *shared, uint64_t endpos)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		if (shared_load(&shared->endpos) == endpos &&
			shared_load(&shared->holdGeneration) > 0)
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
write_spool(const char *dirname, size_t count)
{
	SpoolWriter spool = { 0 };
	const char relation[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\7" "public\0" "dispatch_supervisor\0" "d\0\1\1"
													   "id\0\0\0\0\31\377\377\377\377";
	const char starts[] = { 2, 5, 8, 12 };
	const char ends[] = { 3, 7, 9, 13 };
	check(count <= lengthof(ends) &&
		  spool_writer_open(&spool, dirname, 7, 1, 0, 0, 0),
		  "open the supervisor fixture spool");
	for (size_t i = 0; i < count; i++)
	{
		const char begin[46] = { 'w', [25] = 'B', [33] = starts[i], [45] = i + 1 };
		const char insert[] = {
			'w', [25] = 'I', 0, 0, 0, 7, 'N', 0, 1, 't', 0, 0, 0, 1, 'a' + i
		};
		const char commit[51] = {
			'w', [8] = ends[i], [25] = 'C', [34] = starts[i], [42] = ends[i]
		};
		check(spool_writer_message(&spool, begin, sizeof(begin)) &&
			  (i != 0 || spool_writer_message(&spool, relation, sizeof(relation) - 1)) &&
			  spool_writer_message(&spool, insert, sizeof(insert)) &&
			  spool_writer_message(&spool, commit, sizeof(commit)),
			  "write a supervisor fixture transaction");
	}
	check(spool_writer_flush(&spool), "sync the supervisor fixture spool");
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
wait_children_reaped(pid_t supervisor)
{
	char path[MAXPGPATH];
	char children[BUFSIZE];
	sformat(path, sizeof(path), "/proc/%d/task/%d/children", supervisor, supervisor);
	for (int attempt = 0; attempt < 500; attempt++)
	{
		if (!read_proc(path, children, sizeof(children)))
		{
			return false;
		}
		if (children[0] == '\0')
		{
			return true;
		}
		pg_usleep(10000L);
	}
	return false;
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
wait_supervisor(pid_t supervisor, int code)
{
	int status = 0;
	for (int attempt = 0; attempt < 1500; attempt++)
	{
		if (waitpid(supervisor, &status, WNOHANG) == supervisor)
		{
			return WIFEXITED(status) && WEXITSTATUS(status) == code;
		}
		pg_usleep(10000L);
	}
	(void) kill(-supervisor, SIGKILL);
	(void) waitpid(supervisor, NULL, 0);
	return false;
}


static pid_t
fork_supervisor(CopyDataSpec *copy, StreamSpecs *specs, int report)
{
	alarm(0);
	pid_t supervisor = fork();
	check(supervisor >= 0, "fork the supervisor entry point");
	if (supervisor == 0)
	{
		if (report >= 0)
		{
			(void) close(report);
		}
		if (setpgid(0, 0) != 0)
		{
			_exit(3);
		}
		_exit(follow_supervise_single_slot(copy, specs) ? 0 : 2);
	}
	(void) setpgid(supervisor, supervisor);
	return supervisor;
}


static bool
supervisor_reaped(pid_t supervisor, int code)
{
	bool exited = wait_supervisor(supervisor, code);
	bool reaped = kill(-supervisor, 0) != 0 && errno == ESRCH;
	if (!reaped)
	{
		(void) kill(-supervisor, SIGKILL);
	}
	alarm(15);
	return exited && reaped;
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
	write_spool(specs.paths.dir, 1);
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
	pid_t supervisor = fork_supervisor(&copy, &specs, report[0]);
	(void) close(report[1]);
	bool enabled = testCase != RESUME_ACCEPTED || enable_resume_apply(&specs, report[0]);
	if (!enabled)
	{
		(void) kill(-supervisor, SIGKILL);
	}
	bool failed = supervisor_reaped(supervisor, 2);
	check(enabled, "serve SET_APPLY over TCP while valid resumed receive remains held");
	check(failed, "return an error and reap every follow process");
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


static void
record_receive_cut(StreamSpecs *specs, uint64_t endpos, uint64_t flushed)
{
	specs->private.doneLSN = endpos;
	check(sentinel_update_write_flush_lsn(specs->sourceDB, flushed, flushed) &&
		  stream_record_receive_end(specs, flushed), "record the durable receive finish");
}


static bool
publish_receive_cut(StreamSpecs *specs, uint64_t endpos, uint64_t confirm,
					uint64_t flushed)
{
	record_receive_cut(specs, endpos, flushed);
	shared_store(&specs->shared->confirmLSN, confirm);
	shared_store(&specs->shared->doneLSN, endpos);
	return true;
}


static bool
wait_for_blocked_insert(PGSQL *blocker, char *uri)
{
	PGSQL observer = { 0 };
	if (!pgsql_init(&observer, uri, PGSQL_CONN_TARGET))
	{
		return false;
	}
	char query[BUFSIZE];
	sformat(query, sizeof(query),
			"select exists(select 1 from pg_stat_activity "
			"where %d = any(pg_blocking_pids(pid)))", PQbackendPID(blocker->connection));
	for (int attempt = 0; attempt < 500; attempt++)
	{
		SingleValueResultContext result = { .resultType = PGSQL_RESULT_BOOL };
		if (!pgsql_execute_with_params(&observer, query, 0, NULL, NULL, &result,
									   &parseSingleValueResult) || !result.parsedOk)
		{
			return false;
		}
		if (result.boolVal)
		{
			return true;
		}
		pg_usleep(10000L);
	}
	return false;
}


static bool
receive_lowered_cut(StreamSpecs *specs)
{
	FollowShared *shared = specs->shared;
	DatabaseCatalog *catalog = specs->sourceDB;
	PGSQL blocker = { 0 };
	check(pipeline_state_start(catalog, "receive", 1) &&
		  pgsql_init(&blocker, specs->connStrings->target_pguri, PGSQL_CONN_TARGET) &&
		  pgsql_begin(&blocker) &&
		  pgsql_execute(&blocker, "insert into public.dispatch_supervisor values ('b')"),
		  "block the second transaction on its unique key");
	shared_store(&shared->durableSeq, 1);
	shared_store(&shared->receiveReady, 1);
	check(wait_replay(catalog, 3), "store an intervening W before lowering endpos");
	shared_store(&shared->durableSeq, 3);
	check(wait_shared(&shared->workers[1].progress, 9) &&
		  wait_for_blocked_insert(&blocker, specs->connStrings->target_pguri) &&
		  shared_load(&shared->workers[0].progress) == 3 &&
		  shared_load(&shared->lowWaterMark) == 3 &&
		  sentinel_update_endpos(catalog, 5),
		  "lower endpos below one worker while the other holds back W");
	check(wait_hold(shared, 5),
		  "observe the hold before releasing the earlier commit");
	shared_store(&shared->durableSeq, 4);
	check(pgsql_rollback(&blocker), "release the earlier commit during the cut hold");
	return publish_receive_cut(specs, 5, 5, 13);
}


static bool
receive_quiet_cut(StreamSpecs *specs)
{
	check(pipeline_state_start(specs->sourceDB, "receive", 1), "start quiet receive");
	shared_store(&specs->shared->durableSeq, 2);
	shared_store(&specs->shared->receiveReady, 1);
	return publish_receive_cut(specs, 6, 5, 7);
}


static bool
receive_gap(StreamSpecs *specs)
{
	DatabaseCatalog *catalog = specs->sourceDB;
	CopyDBSentinel sentinel = { 0 };
	check(sentinel_get(catalog, &sentinel) && pipeline_state_start(catalog, "receive", 1),
		  "replace the last receive row on every gap restart");
	if (interruptReceive)
	{
		return false;
	}
	uint64_t endpos = sentinel.endpos;
	shared_store(&specs->shared->durableSeq, gapDurable);
	shared_store(&specs->shared->receiveReady, 1);
	if (endpos == 4 || endpos == 6)
	{
		check(wait_replay(catalog, 3),
			  "store the applied prefix before certifying the gap");
	}
	uint64_t confirm = endpos == 6 ? 5 : endpos;
	return publish_receive_cut(specs, endpos, confirm, gapDurable == 1 ? 3 :
							   (gapDurable == 2 ? 7 : 9));
}


static bool
read_event(int fd, void *value, size_t size)
{
	struct pollfd ready = { .fd = fd, .events = POLLIN };
	return poll(&ready, 1, 5000) == 1 && read(fd, value, size) == (ssize_t) size;
}


static bool
receive_restart_fixture(StreamSpecs *specs)
{
	FollowShared *shared = specs->shared;
	DatabaseCatalog *catalog = specs->sourceDB;
	CopyDBSentinel sentinel = { 0 };
	check(sentinel_get(catalog, &sentinel) &&
		  pipeline_state_start(catalog, "receive", 1),
		  "start receive at the current endpos");
	uint64_t endpos = sentinel.endpos;
	if (endpos == 7)
	{
		shared_store(&shared->durableSeq, 1);
		shared_store(&shared->receiveReady, 1);
		check(wait_replay(catalog, 3), "store W before the final endpos change");
		shared_store(&shared->durableSeq, 2);
		record_receive_cut(specs, 7, 7);
		char release = 0;
		check(write(reportFD, &endpos, sizeof(endpos)) == sizeof(endpos) &&
			  read_event(finishGateFD, &release, 1),
			  "wait for the terminal catalog writer gate");
		shared_store(&shared->confirmLSN, 7);
		shared_store(&shared->doneLSN, 7);
		return true;
	}
	check(write(reportFD, &endpos, sizeof(endpos)) == sizeof(endpos),
		  "report the receive cohort endpos");
	shared_store(&shared->durableSeq, endpos == 12 ? 1 : (endpos == 4 ? 2 : 3));
	shared_store(&shared->receiveReady, 1);
	if (endpos == 12)
	{
		check(wait_shared(&shared->cut, 12) && wait_replay(catalog, 3) &&
			  shared_load(&shared->assignedSeq) == 1 && sentinel_update_endpos(catalog,
																			   5),
			  "lower a published cut while its intervening WAL is absent");
		return wait_shared(&shared->stop, 1);
	}
	check(endpos == 4 || endpos == 5 || endpos == 9,
		  "restart receive at the replacement endpos");
	return publish_receive_cut(specs, endpos, endpos, endpos == 4 ? 7 : 9);
}


static bool
target_at_cut(PGSQL *target, uint64_t confirm, const char *rows)
{
	uint64_t progress0 = 0;
	uint64_t progress1 = 0;
	SingleValueResultContext result = { .resultType = PGSQL_RESULT_BOOL };
	const char *params[] = { rows };
	return pgsql_replication_origin_progress(target, origin0, true, &progress0) &&
		   pgsql_replication_origin_progress(target, origin1, true, &progress1) &&
		   progress0 == confirm && progress1 == confirm &&
		   pgsql_execute_with_params(target,
									 "select coalesce(string_agg(id, '' order by id), '') = $1 "
									 "from public.dispatch_supervisor",
									 1, NULL, params, &result, &parseSingleValueResult) &&
		   result.parsedOk && result.boolVal;
}


static bool
replace_finishing_endpos(DatabaseCatalog *catalog, PGSQL *target,
						 pid_t supervisor, int report, int release)
{
	uint64_t endpos = 0;
	if (!read_event(report, &endpos, sizeof(endpos)) || endpos != 7 ||
		!catalog_open(catalog) || !catalog_begin(catalog, true))
	{
		return false;
	}
	bool ready = write(release, "g", 1) == 1;
#if defined(__linux__)
	ready = ready && wait_children_reaped(supervisor);
#else
	(void) supervisor;
	for (int attempt = 0; ready && attempt < 500 && !target_at_cut(target, 7, "ab");
		 attempt++)
	{
		pg_usleep(10000L);
	}
#endif

	/* The writer transaction blocks an old marker while the workers settle. */
	bool updated = ready && target_at_cut(target, 7, "ab") &&
				   catalog_execute(catalog,
								   "update sentinel set endpos = '0/4' where id = 1");
	bool committed = updated ? catalog_commit(catalog) : catalog_rollback(catalog);
	bool closed = catalog_close(catalog);
	return updated && committed && closed;
}


static void
check_terminal(DatabaseCatalog *catalog, uint64_t endpos,
			   const FollowCheckpoint *expected, bool failMarker)
{
	CopyDBSentinel sentinel = { 0 };
	FollowCheckpoint checkpoint = { 0 };
	PipelineStateEntry apply = { 0 };
	check(catalog_open(catalog) && sentinel_get(catalog, &sentinel) &&
		  sentinel.endpos == endpos && sentinel.replay_lsn == expected->lowWaterMark &&
		  sentinel_get_checkpoint(catalog, 2, &checkpoint) &&
		  checkpoint.lowWaterMark == expected->lowWaterMark &&
		  checkpoint.required[0] == expected->required[0] &&
		  checkpoint.required[1] == expected->required[1] &&
		  pipeline_state_get(catalog, "apply", &apply) &&
		  (failMarker ? !streq(apply.run_state, "done") && apply.run_end_lsn == 0 :
		   streq(apply.run_state, "done") && apply.run_end_lsn == endpos) &&
		  catalog_close(catalog),
		  "record exact endpos separately from W and worker floors");
}


static void
check_cut_assignments(const char *dirname, size_t count, bool parallel,
					  FollowCheckpoint *expected)
{
	DispatchLogReader log;
	SpoolAssignmentRecord record;
	bool found = false;
	const uint64_t ends[] = { 3, 7, 9 };
	const unsigned int workers[] = { 0, 0, 1 };
	*expected = (FollowCheckpoint) {
		.lowWaterMark = 1, .required = {
			1, 1
		}
	};
	check(count <= lengthof(ends) && dispatch_log_open(&log, dirname, 1),
		  "open the cut assignment log");
	for (size_t i = 0; i < count; i++)
	{
		check(dispatch_log_next(&log, UINT64_MAX, &record, &found) && found &&
			  record.seq == i + 1 && record.endLSN == ends[i] && record.worker < 2 &&
			  (!parallel || record.worker == workers[i]),
			  "retain the complete cut assignment prefix");
		expected->lowWaterMark = record.endLSN;
		expected->required[record.worker] = record.endLSN;
	}
	check(dispatch_log_next(&log, UINT64_MAX, &record, &found) && !found,
		  "leave the durable transaction above the cut unassigned");
	dispatch_log_close(&log);
}


static void
reset_target(PGSQL *target, char *lsn)
{
	check(pgsql_execute(target, "truncate public.dispatch_supervisor") &&
		  pgsql_replication_origin_drop(target, origin0) &&
		  pgsql_replication_origin_drop(target, origin1) &&
		  pgsql_replication_origin_create(target, origin0) &&
		  pgsql_replication_origin_create(target, origin1) &&
		  pgsql_replication_origin_advance(target, origin0, lsn) &&
		  pgsql_replication_origin_advance(target, origin1, lsn),
		  "reset the target rows and origins before the cut");
}


static bool
gap_origins(PGSQL *target, uint64_t first, uint64_t second)
{
	uint64_t a = 0, b = 0;
	return pgsql_replication_origin_progress(target, origin0, true, &a) &&
		   pgsql_replication_origin_progress(target, origin1, true, &b) &&
		   a == first && b == second;
}


/* The idle worker blocks in its empty finish transaction until its peer commits. */
static void
stop_second_gap_move(CopyDataSpec *copy, StreamSpecs *specs, PGSQL *target)
{
	PGSQL blocker = { 0 };
	check(pgsql_execute(target, "create schema gap_test") &&
		  pgsql_execute(target,
						"create function gap_test.txid_current() returns bigint language plpgsql as $$ "
						"begin if pg_replication_origin_session_progress(false) = '0/1'::pg_lsn "
						"and txid_current_if_assigned() is null and exists "
						"(select 1 from public.dispatch_supervisor where id = 'a') then "
						"perform pg_advisory_xact_lock(784353); raise exception 'stop before finish'; "
						"end if; return pg_catalog.txid_current(); end $$") &&
		  pgsql_init(&blocker, specs->connStrings->target_pguri, PGSQL_CONN_TARGET) &&
		  pgsql_begin(&blocker) && pgsql_execute(&blocker,
												 "select pg_advisory_xact_lock(784353)")
		  &&
		  setenv("PGOPTIONS", "-c search_path=gap_test,pg_catalog,public", 1) == 0,
		  "install the gate on the idle worker's origin move");
	pid_t supervisor = fork_supervisor(copy, specs, -1);
	check(unsetenv("PGOPTIONS") == 0 && wait_for_blocked_insert(&blocker,
																specs->connStrings->
																target_pguri),
		  "observe the idle worker inside its empty finish transaction");
	for (int i = 0; i < 500 && !gap_origins(target, 5, 1); i++)
	{
		pg_usleep(10000L);
	}
	check(gap_origins(target, 5, 1) && pgsql_rollback(&blocker) &&
		  supervisor_reaped(supervisor, 2) && gap_origins(target, 5, 1) &&
		  pgsql_execute(target, "drop function gap_test.txid_current()") &&
		  pgsql_execute(target, "drop schema gap_test"),
		  "fail after only one worker durably moved into the WAL gap");
}


static void
check_unchanged_refusal(CopyDataSpec *copy, StreamSpecs *specs)
{
	DatabaseCatalog *catalog = specs->sourceDB;
	char *before = NULL, *after = NULL;
	long size = 0, afterSize = 0;
	check(read_file(catalog->dbfile, &before, &size) && size > 0 &&
		  supervisor_reaped(fork_supervisor(copy, specs, -1), 2) &&
		  read_file(catalog->dbfile, &after, &afterSize) && size == afterSize &&
		  memcmp(before, after, size) == 0,
		  "refuse unexplained gap progress before writing the catalog");
	free(before);
	free(after);
}


static void
refuse_gap(CopyDataSpec *copy, StreamSpecs *specs, char *sql)
{
	DatabaseCatalog *catalog = specs->sourceDB;
	check(catalog_open(catalog) && catalog_execute(catalog,
												   "create table saved_gap as select finish_gap from sentinel")
		  &&
		  catalog_execute(catalog, sql) && catalog_close(catalog),
		  "save the real finish interval and install an unexplained origin");
	check_unchanged_refusal(copy, specs);
	check(catalog_open(catalog) && catalog_execute(catalog,
												   "update sentinel set finish_gap=(select finish_gap from saved_gap)")
		  &&
		  catalog_execute(catalog, "drop table saved_gap") && catalog_close(catalog),
		  "restore the originally certified interval");
}


static void
assign_gap_suffix(const char *dirname)
{
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/0000000000000001.asg", dirname);
	int fd = open(path, O_WRONLY | O_APPEND);
	check(fd >= 0, "open the existing assignment prefix");
	for (int i = 0; i < 2; i++)
	{
		SpoolAssignmentRecord assignment = {
			.seq = 2 + i, .endLSN = 7 + i * 2, .worker = 0
		};
		char bytes[SPOOL_ASSIGNMENT_RECORD_MAX];
		size_t size = spool_assignment_encode(&assignment, bytes);
		check(size > 0 && write(fd, bytes, size) == (ssize_t) size,
			  "assign both suffix commits to worker zero");
	}
	check(fsync(fd) == 0 && close(fd) == 0, "sync the suffix assignments");
}


static void
check_gap_repair_bound(const char *dirname)
{
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/0000000000000001.idx", dirname);
	int fd = open(path, O_RDWR);
	off_t offset = SPOOL_INDEX_RECORD_SIZE;
	char original, torn;
	check(fd >= 0 && pread(fd, &original, 1, offset) == 1,
		  "read the second of three retained index records");
	torn = original ^ 1;
	uint64_t durable = 0, before = 0, relations = 0;
	bool header = false;
	FollowCheckpoint gap = {
		.lowWaterMark = 3, .finishWatermark = 3, .finishConfirm =
			5
	};
	check(pwrite(fd, &torn, 1, offset) == 1 &&
		  spool_validate_start(dirname, 7, 3, 3, &durable, &header, &before,
							   &relations) &&
		  header && durable == 3 && before == 2 &&
		  follow_checkpoint_resume_gap(dirname, 3, &gap, before) &&
		  !follow_checkpoint_resume_gap(dirname, 3, &gap, 0),
		  "prove the gap through the retained index before its repairable torn tail");
	check(pwrite(fd, &original, 1, offset) == 1 && close(fd) == 0,
		  "restore the complete suffix for replay");
}


static void
test_disjoint_gap(CopyDataSpec *copy, StreamSpecs *specs, PGSQL *target, FollowCheckpoint
				  applied)
{
	DatabaseCatalog *catalog = specs->sourceDB;
	char *restorePrefix = "update sentinel set replay_lsn='0/3', "
						  "required_origins=x'00000000000000030000000000000001'";
	check(applied.lowWaterMark == 9 && applied.required[0] == 9 && applied.required[1] ==
		  1 &&
		  pgsql_replication_origin_drop(target, origin1) &&
		  pgsql_replication_origin_create(target, origin1) &&
		  pgsql_replication_origin_advance(target, origin1, "0/4") &&
		  catalog_open(catalog) && catalog_execute(catalog, restorePrefix) &&
		  sentinel_update_endpos(catalog, 8) && sentinel_get_checkpoint(catalog, 2,
																		&applied) &&
		  applied.finishWatermark == 3 && applied.finishConfirm == 5,
		  "restore the interval after both suffix commits and before the next checkpoint store");
	FollowCheckpointCursor cursor = { 0 };
	FollowWorkerProgress progress[2] = {
		{ .progress = 9 }, { .progress = 4 }
	};
	bool ready = false;
	check(follow_checkpoint_open(&cursor, specs->paths.dir, applied.lowWaterMark) &&
		  follow_checkpoint_walk(&cursor, &applied, progress, 2, 3) &&
		  applied.lowWaterMark == 9 && applied.required[0] == 9 && applied.required[1] ==
		  1,
		  "reconstruct the indexed W and floors with the idle origin in the preceding gap");
	follow_checkpoint_close(&cursor);
	FollowCheckpoint disk = { 0 };
	check(sentinel_store_finish_gap(catalog, 2, &applied, 10, 10, &ready) && !ready &&
		  sentinel_get_checkpoint(catalog, 2, &disk) && disk.lowWaterMark == 3 &&
		  disk.finishConfirm == 5 &&
		  sentinel_update_endpos(catalog, 10) &&
		  catalog_execute(catalog,
						  "create trigger fail_second_gap before update of finish_gap on sentinel "
						  "begin select raise(ignore); end") &&
		  !sentinel_store_finish_gap(catalog, 2, &applied, 10, 10, &ready) && !ready &&
		  sentinel_get_checkpoint(catalog, 2, &disk) && disk.lowWaterMark == 3 &&
		  disk.finishConfirm == 5,
		  "preserve the old gap and indexed floors on a changed endpos or failed replacement");
	check(catalog_execute(catalog, "drop trigger fail_second_gap") &&
		  sentinel_store_finish_gap(catalog, 2, &applied, 10, 10, &ready) && ready &&
		  sentinel_get_checkpoint(catalog, 2, &disk) && disk.lowWaterMark == 9 &&
		  disk.required[0] == 9 && disk.required[1] == 1 && disk.finishWatermark == 9 &&
		  disk.finishConfirm == 10 &&
		  catalog_close(catalog) && pgsql_replication_origin_advance(target, origin0,
																	 "0/A"),
		  "durably cover the old idle origin before publishing the disjoint interval");
	specs->endpos = 8;
	check(supervisor_reaped(fork_supervisor(copy, specs, -1), 0) && target_at_cut(target,
																				  10,
																				  "abc"),
		  "resume when only the active origin moved into the second gap");
	check_terminal(catalog, 8, &disk, false);

	check(pgsql_replication_origin_drop(target, origin0) &&
		  pgsql_replication_origin_create(target, origin0) &&
		  pgsql_replication_origin_advance(target, origin0, "0/9") &&
		  pgsql_replication_origin_drop(target, origin1) &&
		  pgsql_replication_origin_create(target, origin1) &&
		  pgsql_replication_origin_advance(target, origin1, "0/8") &&
		  catalog_open(catalog) && catalog_execute(catalog, restorePrefix) &&
		  catalog_execute(catalog, "update sentinel set finish_gap=null") &&
		  catalog_close(catalog),
		  "install an unassigned origin below the peer's recoverable W and above stored W");
	check_unchanged_refusal(copy, specs);
}


static void
test_gap_resume(ConnStrings *connections, PGSQL *target, bool partial)
{
	reset_target(target, "0/1");
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	CopyDataSpec copy = { .walWorkers = 2, .followMode = FOLLOW_MODE_PERFORMANCE };
	StreamSpecs specs = {
		.sourceDB = &catalog, .connStrings = connections, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .mode = STREAM_MODE_CATCHUP,
		.origin = "dispatch_supervisor", .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.paths.dir = "/tmp/dispatch-gap-XXXXXX", .startpos = 1,
		.endpos = partial ? 6 : 4, .prefetch = { .name = "receive", .command =
													 receive_gap }
	};
	gapDurable = partial ? 2 : 1;
	uint64_t confirm = partial ? 5 : 4;
	check(mkdtemp(specs.paths.dir) != NULL, "create the gap resume directory");
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) && sentinel_setup(&catalog, 1, specs.endpos, false) &&
		  sentinel_update_apply(&catalog, true) &&
		  catalog_write_wal_workers(&catalog, 2, "performance", NULL, 0) &&
		  catalog_execute(&catalog,
						  "create trigger fail_gap before update of finish_gap on sentinel "
						  "begin select raise(ignore); end") && catalog_close(
			  &catalog),
		  "make the initial durable gap write fail");
	write_spool(specs.paths.dir, gapDurable);
	FollowCheckpoint prefix = { .lowWaterMark = 3, .required = { 3, 1 } };
	check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 2) &&
		  gap_origins(target, 3, 1),
		  "keep both origins at committed work when certification fails");
	check_terminal(&catalog, specs.endpos, &prefix, true);
	check(catalog_open(&catalog) && catalog_execute(&catalog, "drop trigger fail_gap") &&
		  catalog_execute(&catalog,
						  "create trigger fail_gap_marker before insert on pipeline_state "
						  "when new.process_name='apply' and new.run_state='done' "
						  "begin select raise(abort, 'stop before marker'); end")
		  &&
		  catalog_close(&catalog),
		  "allow the origin moves and interrupt the old completion");
	copy.resume = specs.resume = true;
	if (partial)
	{
		stop_second_gap_move(&copy, &specs, target);
	}
	else
	{
		check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 2) &&
			  target_at_cut(target, confirm, "a"),
			  "settle all gap origins before the marker fails");
	}
	check_terminal(&catalog, specs.endpos, &prefix, true);

	FollowCheckpoint saved = { 0 };
	check(catalog_open(&catalog) && sentinel_get_checkpoint(&catalog, 2, &saved) &&
		  saved.finishWatermark == 3 && saved.finishConfirm == confirm &&
		  catalog_execute(&catalog, "drop trigger fail_gap_marker") && catalog_close(
			  &catalog),
		  "persist the safe confirm separately from the applied worker floors");
	specs.endpos = 2;
	refuse_gap(&copy, &specs, "update sentinel set finish_gap=null");
	if (partial)
	{
		refuse_gap(&copy, &specs,
				   "update sentinel set finish_gap=x'00000000000000030000000000000006'");
	}
	interruptReceive = true;
	check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 2),
		  "interrupt a replacement receiver after it clears its prior done row");
	interruptReceive = false;
	check_terminal(&catalog, 2, &prefix, true);
	check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 0) &&
		  target_at_cut(target, confirm, "a"),
		  "finish a lowered endpos from only durable gap evidence");
	check_terminal(&catalog, 2, &prefix, false);

	if (!partial)
	{
		specs.endpos = 5;
		check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 0) && target_at_cut(
				  target, 5, "a") &&
			  pgsql_replication_origin_drop(target, origin1) &&
			  pgsql_replication_origin_create(target, origin1) &&
			  pgsql_replication_origin_advance(target, origin1, "0/4"),
			  "retain an idle origin inside the extended interval at the same indexed W");
		specs.endpos = 2;
		check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 0) && target_at_cut(
				  target, 5, "a"),
			  "settle the interior origin on a fresh process at a lower endpos");
		check_terminal(&catalog, 2, &prefix, false);
	}

	write_spool(specs.paths.dir, 3);
	if (!partial)
	{
		check_gap_repair_bound(specs.paths.dir);
		assign_gap_suffix(specs.paths.dir);
	}
	gapDurable = 3;
	specs.endpos = 9;
	check(supervisor_reaped(fork_supervisor(&copy, &specs, -1), 0) && target_at_cut(
			  target, 9, "abc"),
		  "replay the previously excluded commits exactly once after raising endpos");
	check_cut_assignments(specs.paths.dir, 3, false, &prefix);
	check_terminal(&catalog, 9, &prefix, false);
	if (!partial)
	{
		test_disjoint_gap(&copy, &specs, target, prefix);
	}
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(specs.paths.dir, true), "remove the recovered gap fixture");
}


static void
test_cut(ConnStrings *connections, PGSQL *target, CutCase testCase)
{
	reset_target(target, "0/1");
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	CopyDataSpec copy = { .walWorkers = 2, .followMode = FOLLOW_MODE_PERFORMANCE };
	bool failMarker = testCase == MARKER_FAILURE;
	bool lowered = testCase == LOWERED_CUT || failMarker;
	bool gap = testCase == GAP_RESTART;
	bool finishRestart = testCase == FINISH_RESTART;
	StreamSpecs specs = {
		.sourceDB = &catalog, .connStrings = connections, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .mode = STREAM_MODE_CATCHUP,
		.origin = "dispatch_supervisor", .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.paths.dir = "/tmp/dispatch-supervisor-cut-XXXXXX", .startpos = 1,
		.endpos = lowered ? 0 : (gap ? 12 : (finishRestart ? 7 : 6)),
		.prefetch = { .name = "receive", .command = lowered ? receive_lowered_cut :
													receive_quiet_cut }
	};
	int report[2] = { -1, -1 };
	int gate[2] = { -1, -1 };
	if (gap || finishRestart)
	{
		check(pipe(report) == 0 && fcntl(report[0], F_SETFL, O_NONBLOCK) == 0,
			  "create the bounded receive cohort report pipe");
		reportFD = report[1];
		specs.prefetch.command = receive_restart_fixture;
	}
	if (finishRestart)
	{
		check(pipe(gate) == 0, "create the terminal writer gate pipe");
		finishGateFD = gate[0];
	}
	check(mkdtemp(specs.paths.dir) != NULL, "create the cut fixture directory");
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) && sentinel_setup(&catalog, 1, specs.endpos, false) &&
		  sentinel_update_apply(&catalog, true) &&
		  catalog_write_wal_workers(&catalog, 2, "performance", NULL, 0),
		  "initialize the sentinel for the cut fixture");
	if (failMarker)
	{
		check(catalog_execute(&catalog,
							  "create trigger reject_done before update on pipeline_state "
							  "when new.process_name = 'apply' and new.run_state = 'done' "
							  "begin select raise(abort, 'reject cut marker'); end"),
			  "make the terminal marker write fail");
	}
	if (finishRestart)
	{
		check(catalog_execute(&catalog,
							  "create trigger reject_stale_cut before insert on pipeline_state "
							  "when new.process_name = 'apply' and new.run_state = 'done' "
							  "and new.run_end_lsn = '0/7' "
							  "begin select raise(abort, 'reject stale cut marker'); end"),
			  "reject a stale terminal marker for the superseded endpos");
	}
	check(catalog_close(&catalog), "close the cut fixture catalog before forking");
	write_spool(specs.paths.dir, lowered ? 4 : (gap ? 3 : 2));
	pid_t supervisor = fork_supervisor(&copy, &specs, report[0]);
	if (finishRestart)
	{
		(void) close(gate[0]);
		(void) close(report[1]);
		bool updated = replace_finishing_endpos(&catalog, target, supervisor, report[0],
												gate[1]);
		(void) close(gate[1]);
		if (!updated)
		{
			(void) kill(-supervisor, SIGKILL);
		}
		bool reaped = supervisor_reaped(supervisor, 0);
		uint64_t newEndpos = 0;
		check(updated && reaped && read(report[0], &newEndpos, sizeof(newEndpos)) ==
			  sizeof(newEndpos) && newEndpos == 4,
			  "restart the finished worker cohort without writing its stale marker");
		(void) close(report[0]);
	}
	else
	{
		check(supervisor_reaped(supervisor, failMarker ? 2 : 0),
			  "finish at the cut only when the marker can be written, and reap every process");
	}
	FollowCheckpoint expected;
	check_cut_assignments(specs.paths.dir, lowered ? 3 : (finishRestart ? 2 : 1),
						  lowered, &expected);
	check(target_at_cut(target, lowered ? 9 : (finishRestart ? 7 : 5),
						lowered ? "abc" : (finishRestart ? "ab" : "a")),
		  "commit exactly the target prefix and flush both origins at the confirm position");
	if (failMarker)
	{
		expected = (FollowCheckpoint) {
			.lowWaterMark = 3, .required = {
				3, 1
			}
		};
	}
	check_terminal(&catalog, finishRestart ? 4 : (lowered || gap ? 5 : 6),
				   &expected, failMarker);

	if (gap)
	{
		check(catalog_open(&catalog) && sentinel_update_endpos(&catalog, 9) &&
			  catalog_close(&catalog),
			  "raise endpos across the previously unassigned gap");
		copy.resume = true;
		specs.resume = true;
		specs.endpos = 9;
		pid_t resumed = fork_supervisor(&copy, &specs, report[0]);
		(void) close(report[1]);
		check(supervisor_reaped(resumed, 0),
			  "finish the raised endpos in a resumed cohort");
		const uint64_t cohorts[] = { 12, 5, 9 };
		uint64_t events[lengthof(cohorts) + 1];
		check(read(report[0], events, sizeof(events)) == sizeof(cohorts) &&
			  memcmp(events, cohorts, sizeof(cohorts)) == 0,
			  "use a new receive cohort at each replacement endpos");
		(void) close(report[0]);
		check_cut_assignments(specs.paths.dir, 3, false, &expected);
		check(target_at_cut(target, 9, "abc"), "apply the intervening WAL exactly once");
		check_terminal(&catalog, 9, &expected, false);
	}
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(specs.paths.dir, true), "remove the cut fixture directory");
}


static bool
receive_bootstrap_cut(StreamSpecs *specs)
{
	FollowShared *shared = specs->shared;
	DatabaseCatalog *catalog = specs->sourceDB;
	CopyDBSentinel sentinel = { 0 };
	check(sentinel_get(catalog, &sentinel) && sentinel.apply &&
		  shared_load(&shared->prefetchFeedback) == 0 && startLogicalStreaming(specs),
		  "start the live pgoutput receiver with bootstrap feedback held");
	check(shared_load(&shared->doneLSN) == sentinel.endpos &&
		  shared_load(&shared->confirmLSN) == sentinel.endpos &&
		  shared_load(&shared->durableSeq) == 0,
		  "receive exact endpos below the live slot creation point without eligible WAL");
	check(wait_shared(&shared->workers[0].progress, sentinel.startpos) &&
		  wait_shared(&shared->workers[1].progress, sentinel.startpos) &&
		  wait_shared(&shared->cut, sentinel.startpos) && shared_load(&shared->go) == 0 &&
		  shared_load(&shared->assignedSeq) == 0 && shared_load(&shared->lowWaterMark) ==
		  0 &&
		  sentinel_get(catalog, &sentinel) && sentinel.replay_lsn == 0,
		  "hold the first W and keep the worker gate closed before finish");

	PGSQL source = { 0 };
	uint64_t flushed = 0;
	check(pgsql_init(&source, specs->connStrings->source_pguri, PGSQL_CONN_SOURCE) &&
		  pgsql_server_version(&source) &&
		  pgsql_current_wal_flush_lsn(&source, &flushed) && flushed > sentinel.startpos,
		  "flush unpublished source WAL above the slot creation point");

	/* The first keepalive can end the live receive at the creation point. */
	LogicalTrackLSN tracking = { .written_lsn = flushed, .flushed_lsn = flushed };
	LogicalStreamContext feedback = {
		.private = &specs->private, .tracking = &tracking, .forceFeedback = true
	};
	check(streamFeedback(&feedback) && tracking.written_lsn == flushed &&
		  tracking.flushed_lsn == sentinel.startpos,
		  "cap held source feedback at the recorded slot flush position");
	return true;
}


static void
test_bootstrap_cut(ConnStrings *connections, PGSQL *target)
{
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	ConnStrings slotConnections = *connections;
	slotConnections.source_pguri = connections->target_pguri;
	CopyDataSpec copy = {
		.walWorkers = 2, .followMode = FOLLOW_MODE_PERFORMANCE, .resume = true
	};
	StreamSpecs specs = {
		.sourceDB = &catalog, .connStrings = &slotConnections, .walWorkers = 2,
		.followMode = FOLLOW_MODE_PERFORMANCE, .mode = STREAM_MODE_CATCHUP,
		.origin = "dispatch_supervisor", .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.slot.slotName = "dispatch_supervisor_cut",
		.slot.publicationName = "dispatch_supervisor_cut",
		.paths.dir = "/tmp/dispatch-supervisor-bootstrap-XXXXXX",
		.pipe_rt = { -1, -1 }, .maxReplayDBSize = 1024 * 1024, .resume = true,
		.prefetch = { .name = "receive", .command = receive_bootstrap_cut }
	};
	specs.pluginOptions = (KeyVal) {
		.count = 2, .keywords = { "proto_version", "publication_names" },
		.values = { "1", specs.slot.publicationName }
	};
	LogicalStreamClient stream = { 0 };
	check(mkdtemp(specs.paths.dir) != NULL &&
		  pgsql_execute(target, "create publication dispatch_supervisor_cut") &&
		  buildReplicationURI(slotConnections.source_pguri,
							  &slotConnections.logrep_pguri) &&
		  pgsql_init_stream(&stream, slotConnections.logrep_pguri, specs.paths.dir,
							specs.slot.plugin, specs.slot.slotName, 0, 0) &&
		  pgsql_create_logical_replication_slot(&stream, &specs.slot) && specs.slot.lsn >
		  1,
		  "create a live source slot and capture its consistent point");
	pgsql_finish(&stream.pgsql);
	char consistent[PG_LSN_MAXLENGTH];
	sformat(consistent, sizeof(consistent), "%X/%X", LSN_FORMAT_ARGS(specs.slot.lsn));
	reset_target(target, consistent);
	specs.startpos = specs.slot.lsn;
	specs.endpos = specs.startpos - 1;
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) &&
		  sentinel_setup(&catalog, specs.startpos, specs.endpos, false) &&
		  sentinel_update_apply(&catalog, true) &&
		  catalog_write_wal_workers(&catalog, 2, "performance", NULL, 0) &&
		  catalog_write_replication_slot(&catalog, &specs.slot) && catalog_close(
			  &catalog),
		  "record the creation point beside the held first checkpoint");
	pid_t supervisor = fork_supervisor(&copy, &specs, -1);
	check(supervisor_reaped(supervisor, 0), "finish a corroborated empty bootstrap cut");
	FollowCheckpoint expected = {
		.lowWaterMark = specs.startpos, .required = { specs.startpos, specs.startpos }
	};
	check_terminal(&catalog, specs.endpos, &expected, false);
	uint64_t assigned = 0;
	uint64_t slotLSN = 0;
	bool exists = false;
	check(dispatch_checkpoint_bound(specs.paths.dir, specs.startpos, 2, &assigned) &&
		  assigned == 0 && target_at_cut(target, specs.startpos, "") &&
		  pgsql_server_version(target) &&
		  pgsql_replication_slot_exists(target, specs.slot.slotName, &exists, &slotLSN) &&
		  exists && slotLSN == specs.startpos &&
		  pgsql_drop_replication_slot(target, specs.slot.slotName) &&
		  pgsql_execute(target, "drop publication dispatch_supervisor_cut"),
		  "finish the held bootstrap without assigning WAL, changing rows, or moving the slot");
	free(slotConnections.logrep_pguri);
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(specs.paths.dir, true), "remove the bootstrap cut fixture directory");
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
	check(setenv("PGCOPYDB_APPLY_GROUP_TXNS", "1", 1) == 0,
		  "commit each cut fixture transaction separately");
	test_cut(&connections, &target, QUIET_CUT);
	test_cut(&connections, &target, LOWERED_CUT);
	test_cut(&connections, &target, MARKER_FAILURE);
	test_cut(&connections, &target, GAP_RESTART);
	test_cut(&connections, &target, FINISH_RESTART);
	test_gap_resume(&connections, &target, true);
	test_gap_resume(&connections, &target, false);
	test_bootstrap_cut(&connections, &target);
	check(pgsql_replication_origin_drop(&target, origin0) &&
		  pgsql_replication_origin_drop(&target, origin1) &&
		  pgsql_execute(&target, "drop table public.dispatch_supervisor"),
		  "remove supervisor target fixture");
	free(connections.target_pguri);
	puts("PASS: supervisor integration");
	return EXIT_SUCCESS;
}
