#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#include "ld_stream.h"
#include "ld_shared.h"
#include "signals.h"


static void
check(bool ok, const char *what)
{
	if (!ok)
	{
		printf("FAIL: %s\n", what);
		exit(1);
	}
}


static bool
child_ok(pid_t pid)
{
	int status = 0;

	return waitpid(pid, &status, 0) == pid &&
		   WIFEXITED(status) && WEXITSTATUS(status) == 0;
}


typedef enum
{
	PROGRESS, STOP, PARENT_EXIT
} WaitCase;


/* The middle process is the waiter's parent, so the test can observe its death. */
static void
test_wait(FollowShared *shared, WaitCase reason)
{
	int result[2], release[2];
	char byte = 0;
	check(pipe(result) == 0 && pipe(release) == 0, "open wait test pipes");
	shared_store(&shared->stop, 0);
	pid_t parent = fork();
	check(parent >= 0, "fork waiter's parent");

	if (parent == 0)
	{
		close(result[0]);
		close(release[1]);
		pid_t self = getpid();
		pid_t child = fork();
		if (child == 0)
		{
			close(release[0]);
			if (write(result[1], "r", 1) != 1)
			{
				_exit(2);
			}
			bool ready = shared_wait(shared, &shared->workers[1].progress, 20, self);
			_exit(write(result[1], ready ? "y" : "n", 1) == 1 ? 0 : 2);
		}
		close(result[1]);
		if (child < 0 || read(release[0], &byte, 1) != 0)
		{
			_exit(2);
		}
		_exit(reason == PARENT_EXIT || child_ok(child) ? 0 : 2);
	}

	close(result[1]);
	close(release[0]);
	check(read(result[0], &byte, 1) == 1 && byte == 'r', "waiter started");
	struct pollfd fd = { .fd = result[0], .events = POLLIN };
	check(poll(&fd, 1, 30) == 0, "waiter blocks below the requested progress");

	if (reason == PROGRESS)
	{
		check(shared_publish(&shared->workers[1], 20), "publish waited progress");
	}
	else if (reason == STOP)
	{
		shared_store(&shared->stop, 1);
	}

	close(release[1]);
	check(poll(&fd, 1, 3000) == 1 && read(result[0], &byte, 1) == 1 &&
		  byte == (reason == PROGRESS ? 'y' : 'n'), "waiter returned for its cause");
	close(result[0]);
	check(child_ok(parent), "waiter's parent exited cleanly");
}


/* One non-empty pgoutput transaction, with small LSNs in network byte order. */
static bool
spool_txn(SpoolWriter *spool, char final)
{
	char begin[46] = { [0] = 'w', [25] = 'B', [33] = final, [45] = 1 };
	char insert[26] = { [0] = 'w', [25] = 'I' };
	char commit[51] = {
		[0] = 'w', [8] = final + 1, [25] = 'C', [34] = final, [42] = final + 1
	};

	return spool_writer_message(spool, begin, sizeof(begin)) &&
		   spool_writer_message(spool, insert, sizeof(insert)) &&
		   spool_writer_message(spool, commit, sizeof(commit));
}


static void
test_receive(FollowShared *shared)
{
	StreamSpecs specs = {
		.shared = shared, .followMode = FOLLOW_MODE_PERFORMANCE,
		.slot.plugin = STREAM_PLUGIN_PGOUTPUT, .maxReplayDBSize = 65536
	};
	StreamContext *stream = &specs.private;
	SpoolWriter *spool = &stream->spool;
	LogicalTrackLSN tracking = { 0 };
	LogicalStreamContext context = { .private = stream, .tracking = &tracking };
	LogicalStreamClient client = { .system.identifier = 7, .system.timeline = 1 };

	stream->specs = &specs;
	stream->rawSpool = true;
	strlcpy(specs.paths.dir, "/tmp/dispatch-XXXXXX", sizeof(specs.paths.dir));
	check(mkdtemp(specs.paths.dir) != NULL && stream_open_raw_spool(&specs, &client),
		  "open receive spool");
	check(spool_txn(spool, 5) && shared_load(&shared->durableSeq) == 0,
		  "buffered index has not been published");
	stream->batchTxns = 1;
	check(streamIdle(&context) && shared_load(&shared->durableSeq) == 1,
		  "receive publishes the synced index");

	check(spool_txn(spool, 9) && close(spool->index.fd) == 0,
		  "interrupt the index write");
	spool->index.fd = -1;
	stream->batchTxns = 1;
	check(!streamIdle(&context) && shared_load(&shared->durableSeq) == 1,
		  "a failed index flush leaves the published sequence in place");
	spool_writer_close(spool);
	stream->spoolOpen = false;
	shared_store(&shared->durableSeq, 0);
	check(stream_open_raw_spool(&specs, &client) && shared_load(&shared->durableSeq) == 1,
		  "resume publishes the durable backlog before fresh WAL");
	spool_writer_close(spool);

	stream->endpos = 100;
	stream->beginFinalLSN = 95;
	stream->transactionInProgress = true;
	context.cur_record_lsn = 101;
	check(streamCloseFile(&context, true) &&
		  shared_load(&shared->doneLSN) == 100 &&
		  shared_load(&shared->confirmLSN) == 95, "receive caps confirm inside COMMIT");

	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	PipelineStateEntry state = { 0 };
	specs.sourceDB = &catalog;
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", specs.paths.dir);
	check(catalog_init(&catalog) && pipeline_state_start(&catalog, "receive", 1),
		  "start receive in the source catalog");
	asked_to_stop = 1;
	check(streamCloseFile(&context, true) && shared_load(&shared->doneLSN) == 0 &&
		  shared_load(&shared->confirmLSN) == 0 &&
		  stream_record_receive_end(&specs, 99) &&
		  pipeline_state_get(&catalog, "receive", &state) &&
		  streq(state.run_state, "done") && state.run_end_lsn == 0,
		  "a stopped receive persists no endpos");
	asked_to_stop = 0;
	check(catalog_close(&catalog), "close the source catalog");
	(void) semaphore_finish(&catalog.sema);
}


int
main(void)
{
	alarm(15);
	FollowShared *shared = shared_create();
	check(shared != NULL, "create shared area");
	FollowWorkerProgress *worker = &shared->workers[0];
	check(shared_load(&worker->progress) == 0, "worker starts unpublished");
	pid_t child = fork();
	check(child >= 0, "fork publisher");
	if (child == 0)
	{
		_exit(shared_publish(worker, 42) ? 0 : 2);
	}
	check(child_ok(child), "publisher exited cleanly");
	check(shared_load(&worker->progress) == 42, "parent sees child's publication");
	check(!shared_publish(worker, 41) && shared_publish(worker, 42) &&
		  shared_load(&worker->progress) == 42, "progress cannot fall");
	shared_raise_want(worker, 90);
	shared_raise_want(worker, 70);
	check(shared_load(&worker->want) == 90, "lower want preserves higher mark");

	test_wait(shared, PARENT_EXIT);
	test_wait(shared, STOP);
	test_wait(shared, PROGRESS);

	test_receive(shared);
	check(shared_destroy(shared), "release shared area");
	puts("PASS: shared");
	return 0;
}
