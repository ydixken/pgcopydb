#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "env_utils.h"
#include "file_utils.h"
#include "ld_dispatch.h"
#include "ld_facts.h"
#include "ld_pgoutput.h"
#include "ld_stream.h"

#define LOG_FIRST_SEGMENT "0000000000000001.asg"

typedef enum FixtureKind
{
	FIXTURE_KEYED, FIXTURE_CONFLICT, FIXTURE_BARRIERS, FIXTURE_DEFINITION
} FixtureKind;


static void
check(bool ok, const char *what)
{
	if (!ok)
	{
		printf("FAIL: %s\n", what);
		exit(1);
	}
}


static uint64_t
end_lsn(uint64_t seq)
{
	return 2 * seq + 1;
}


static void
spool_fixture(const char *dirname, unsigned int count, FixtureKind fixture)
{
	SpoolWriter spool = { 0 };
	check(spool_writer_open(&spool, dirname, 7, 1, 0, 0, 0), "open dispatch spool");

	char relation[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\7" "dispatch_log\0" "fixture\0" "d\0\1\1"
												 "id\0\0\0\0\31\377\377\377\377";
	char other[] =
		"w\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0"
		"R\0\0\0\10" "dispatch_log\0" "other\0" "d\0\1\1"
												"id\0\0\0\0\31\377\377\377\377";

	for (unsigned int seq = 1; seq <= count; seq++)
	{
		uint64_t end = end_lsn(seq);
		char begin[46] = {
			'w', [25] = 'B', [32] = (end - 1) >> 8, [33] = end - 1,
			[44] = seq >> 8, [45] = seq
		};
		bool insert = fixture == FIXTURE_BARRIERS || fixture == FIXTURE_DEFINITION ||
					  seq <= 2;
		char change[] = {
			'w', [25] = insert ? 'I' : 'U', 0, 0, 0, 7,
			'N', 0, 1, 't', 0, 0, 0, 1, seq == 2 ? 'b' : 'a'
		};
		char truncate[35] = { 'w', [25] = 'T', [29] = 1, [34] = 7 };
		char commit[51] = {
			'w', [7] = end >> 8, [8] = end, [25] = 'C',
			[33] = (end - 1) >> 8, [34] = end - 1, [41] = end >> 8, [42] = end
		};
		bool barrier = fixture == FIXTURE_BARRIERS && (seq == 4 || seq == 5);
		bool changed = fixture == FIXTURE_DEFINITION && seq == 2;
		if (changed)
		{
			relation[SPOOL_XLOGDATA_HEADER_SIZE + 5 + sizeof("dispatch_log") +
					 sizeof("fixture")] = 'f';
			change[SPOOL_XLOGDATA_HEADER_SIZE + sizeof(uint32_t)] = 8;
		}
		if (fixture == FIXTURE_BARRIERS && (seq == 3 || seq == 6))
		{
			change[sizeof(change) - 1] = 'c';
		}

		check(spool_writer_message(&spool, begin, sizeof(begin)) &&
			  ((seq != 1 && !changed) || spool_writer_message(&spool, relation,
															  sizeof(relation) -
															  1)) &&
			  (!changed || spool_writer_message(&spool, other, sizeof(other) - 1)) &&
			  spool_writer_message(&spool, barrier ? truncate : change,
								   barrier ? sizeof(truncate) : sizeof(change)),
			  "write fixture WAL");
		if (fixture == FIXTURE_CONFLICT && seq == 3)
		{
			change[sizeof(change) - 1] = 'b';
			check(spool_writer_message(&spool, change, sizeof(change)),
				  "write the change that crosses workers");
		}
		check(spool_writer_message(&spool, commit, sizeof(commit)), "commit fixture WAL");
	}

	check(spool_writer_flush(&spool), "sync dispatch spool");
	spool_writer_close(&spool);
}


static DispatchRunOptions
open_fixture(char *dirname, DatabaseCatalog *catalog, PGSQL *target,
			 unsigned int count, FixtureKind fixture)
{
	check(mkdtemp(dirname) != NULL, "create dispatch fixture directory");
	spool_fixture(dirname, count, fixture);
	catalog->type = DATABASE_CATALOG_TYPE_SOURCE;
	sformat(catalog->dbfile, sizeof(catalog->dbfile), "%s/source.db", dirname);
	check(catalog_init(catalog), "open dispatch fixture catalog");

	FollowShared *shared = shared_create();
	check(shared != NULL, "create dispatcher shared area");
	return (DispatchRunOptions) {
			   .dirname = dirname, .shared = shared, .catalog = catalog, .target = target,
			   .workerCount = 2, .groupMaxTxns = 100, .groupMaxRows = 10000,
			   .barrierRows = 100000
	};
}


static void
close_fixture(DispatchRunOptions *options)
{
	check(shared_destroy(options->shared) && catalog_close(options->catalog),
		  "close dispatch fixture");
	(void) semaphore_finish(&options->catalog->sema);
	check(rmtree(options->dirname, true), "remove dispatch fixture directory");
}


typedef struct BatchSync
{
	const DispatchRunOptions *options;
	uint64_t stopAt;
	uint64_t synced;
	uint64_t beforeSync;
	uint64_t ends[512];
	size_t files;
	size_t directories;
	bool failDirectory;
} BatchSync;


static bool
batch_sync(const char *path, int fd, void *arg)
{
	BatchSync *sync = arg;
	const DispatchRunOptions *options = sync->options;
	uint64_t published = shared_load(&options->shared->assignedSeq);

	if (streq(path, options->dirname))
	{
		check(sync->files == 1 && sync->directories == 0 &&
			  published == sync->beforeSync,
			  "sync the new directory entry before publishing");
		sync->directories++;
		if (sync->failDirectory)
		{
			errno = EIO;
			return false;
		}
		return fsync(fd) == 0;
	}

	check(published == sync->synced, "assignment batch is unpublished at file sync");
	struct stat st = { 0 };
	check(fstat(fd, &st) == 0 && st.st_size > 0, "write assignments before file sync");

	DispatchLogReader reader = { 0 };
	SpoolAssignmentRecord record = { 0 };
	bool found = true;
	check(dispatch_log_open(&reader, options->dirname, 1), "open a live assignment file");
	for (uint64_t i = 1; i <= published; i++)
	{
		check(dispatch_log_next(&reader, published, &record, &found) && found &&
			  record.seq == i,
			  "read the published assignment prefix");
	}
	check(dispatch_log_next(&reader, published, &record, &found) && !found,
		  "the live reader stops before an unpublished assignment");
	uint64_t seq = published;
	while (reader.offset < (uint64_t) st.st_size)
	{
		check(dispatch_log_next(&reader, UINT64_MAX, &record, &found) && found &&
			  record.seq == ++seq, "the reader resumes at the same sequence");
	}
	dispatch_log_close(&reader);

	check(seq > sync->synced && sync->files < sizeof(sync->ends) / sizeof(sync->ends[0]),
		  "each assignment batch sync adds records");
	sync->beforeSync = published;
	sync->synced = seq;
	sync->ends[sync->files++] = seq;
	if (seq >= sync->stopAt)
	{
		shared_store(&options->shared->stop, 1);
	}
	return fsync(fd) == 0;
}


static void
test_batches(PGSQL *target, bool failDirectory)
{
	char dirname[] = "/tmp/dispatch-batches-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 260,
											  FIXTURE_CONFLICT);
	BatchSync sync = {
		.options = &options, .stopAt = 259, .failDirectory = failDirectory
	};
	options.sync = batch_sync;
	options.syncContext = &sync;
	shared_store(&options.shared->durableSeq, 259);

	if (failDirectory)
	{
		check(!dispatch_run(&options) && sync.directories == 1 &&
			  shared_load(&options.shared->assignedSeq) == 0,
			  "a failed directory sync leaves the assignment unpublished");
	}
	else
	{
		check(dispatch_run(&options), "run the dispatcher on durable index records");
		check(sync.files >= 2 && sync.ends[0] == 1 && sync.ends[1] == 2,
			  "an idle worker's first assignment ends the batch");
		check(sync.files >= 3 && sync.ends[2] == 258, "256 records end the batch");
		check(sync.files == 4 && sync.ends[3] == 259 &&
			  shared_load(&options.shared->assignedSeq) == 259,
			  "the end of the durable index flushes the last batch");
		check(sync.directories == 1, "sync the assignment directory once on creation");

		DispatchLogReader reader = { 0 };
		SpoolAssignmentRecord assignment = { 0 };
		check(dispatch_log_open(&reader, dirname, 1),
			  "open the published assignment log");
		for (uint64_t seq = 1; seq <= 259; seq++)
		{
			bool found = false;
			check(dispatch_log_next(&reader, 259, &assignment, &found) && found &&
				  assignment.seq == seq && assignment.endLSN == end_lsn(seq) &&
				  assignment.worker == (seq == 2 ? 1 : 0) &&
				  assignment.waitCount == (seq == 3 ? 1 : 0) && !assignment.barrier,
				  "the dispatcher logs affinity decisions in source commit order");
			if (seq == 3)
			{
				check(assignment.waits[0].worker == 1 && assignment.waits[0].endLSN ==
					  end_lsn(2),
					  "the assignment log preserves the cross-worker wait");
			}
		}
		dispatch_log_close(&reader);
	}
	close_fixture(&options);
}


typedef struct RecoverySync
{
	const DispatchRunOptions *options;
	long expectedSize;
	size_t appendSize;
	size_t files;
	size_t directories;
	bool failFile;
} RecoverySync;


static bool
recovery_sync(const char *path, int fd, void *arg)
{
	RecoverySync *sync = arg;
	bool directory = streq(path, sync->options->dirname);
	bool append = sync->appendSize > 0 && sync->files == 1 && !directory;
	check(shared_load(&sync->options->shared->assignedSeq) == (append ? 2 : 0),
		  "startup tail stays unpublished until its assignment file is synced");

	if (directory)
	{
		sync->directories++;
	}
	else
	{
		struct stat st = { 0 };
		long size = sync->expectedSize + (append ? sync->appendSize : 0);
		check(fstat(fd, &st) == 0 && st.st_size == size,
			  "startup sync covers exactly the surviving prefix");
		sync->files++;
		if (sync->failFile)
		{
			errno = EIO;
			return false;
		}
	}
	if (append)
	{
		shared_store(&sync->options->shared->stop, 1);
	}
	return fsync(fd) == 0;
}


static void
test_recovery(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-recovery-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 3,
											  FIXTURE_KEYED);
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/%s", dirname, LOG_FIRST_SEGMENT);
	shared_store(&options.shared->durableSeq, 2);
	shared_store(&options.shared->stop, 1);

	char bytes[2 * SPOOL_ASSIGNMENT_RECORD_MAX];
	SpoolAssignmentRecord first = { .seq = 1, .endLSN = end_lsn(1), .worker = 1 };
	SpoolAssignmentRecord last = {
		.seq = 2, .endLSN = end_lsn(2), .waitCount = 1,
		.waits = {
			{ .worker = 1, .endLSN = end_lsn(1) }
		}
	};
	check(facts_store(&catalog, 7, 0, FACT_KEYED, first.endLSN),
		  "record the relation facts established by the recovered prefix");
	size_t prefix = spool_assignment_encode(&first, bytes);
	size_t tail = spool_assignment_encode(&last, bytes + prefix);
	check(prefix > 0 && tail > 0, "encode the immutable recovery fixture");

	for (size_t cut = 0; cut <= tail; cut++)
	{
		uint64_t lastSeq = cut == tail ? 2 : 1;
		size_t valid = cut == tail ? prefix + tail : prefix;
		RecoverySync sync = { .options = &options, .expectedSize = valid };
		options.sync = recovery_sync;
		options.syncContext = &sync;
		shared_store(&options.shared->assignedSeq, 0);

		check(write_file(bytes, prefix + cut, path),
			  "write a cut of the final assignment");
		check(dispatch_run(&options), "recover an assignment log at startup");
		check(sync.files == 1 && sync.directories == 1 &&
			  shared_load(&options.shared->assignedSeq) == lastSeq,
			  "startup syncs the existing tail before publishing it");
		char *surviving = NULL;
		long size = 0;
		check(read_file(path, &surviving, &size) && size == valid &&
			  memcmp(bytes, surviving, valid) == 0,
			  "startup truncates only the torn tail and preserves every valid byte");
		free(surviving);

		DispatchLogReader reader = { 0 };
		SpoolAssignmentRecord record = { 0 };
		bool found = false;
		check(dispatch_log_open(&reader, dirname, 1) &&
			  dispatch_log_next(&reader, lastSeq, &record, &found) && found &&
			  record.seq == 1 && record.worker == first.worker && record.waitCount == 0,
			  "recovery keeps the original first worker");
		check(dispatch_log_next(&reader, lastSeq, &record, &found) &&
			  (lastSeq == 1 ? !found : found && record.seq == 2 && record.worker ==
			   last.worker &&
			   record.waitCount == 1 && record.waits[0].worker == first.worker &&
			   record.waits[0].endLSN == first.endLSN),
			  "recovery returns only the original complete assignments");
		dispatch_log_close(&reader);
	}

	RecoverySync sync = {
		.options = &options, .expectedSize = prefix + tail, .failFile = true
	};
	options.syncContext = &sync;
	shared_store(&options.shared->assignedSeq, 0);
	check(!dispatch_run(&options) && sync.files == 1 && sync.directories == 0 &&
		  shared_load(&options.shared->assignedSeq) == 0,
		  "a failed startup file sync leaves the assignment unpublished");

	sync = (RecoverySync) {
		.options = &options, .expectedSize = prefix + tail,
		.appendSize = prefix
	};
	check(shared_publish(&options.shared->workers[first.worker], first.endLSN) &&
		  shared_publish(&options.shared->workers[last.worker], last.endLSN),
		  "workers finish the recovered assignments");
	shared_store(&options.shared->durableSeq, 3);
	shared_store(&options.shared->stop, 0);
	check(dispatch_run(&options) && sync.files == 2 && sync.directories == 1 &&
		  shared_load(&options.shared->assignedSeq) == 3,
		  "restart appends only the next assignment");
	char *contents = NULL;
	long size = 0;
	check(read_file(path, &contents, &size) && size == 2 * prefix + tail &&
		  memcmp(bytes, contents, prefix + tail) == 0,
		  "new assignments leave the recovered assignments byte-for-byte intact");
	free(contents);

	first.waitCount = 1;
	first.waits[0] = (SpoolAssignmentWait) {
		.worker = 0, .endLSN = first.endLSN - 1
	};
	size_t impossible = spool_assignment_encode(&first, bytes);
	check(impossible > 0 && write_file(bytes, impossible, path),
		  "write an impossible but checksummed recovered wait");
	sync = (RecoverySync) {
		.options = &options, .expectedSize = impossible
	};
	shared_store(&options.shared->assignedSeq, 0);
	check(!dispatch_run(&options) && sync.files == 0 &&
		  shared_load(&options.shared->assignedSeq) == 0,
		  "recovery refuses a wait with no earlier assignment on that worker");

	first.waitCount = 0;
	check(spool_assignment_encode(&first, bytes) == prefix &&
		  spool_assignment_encode(&last, bytes + prefix) == tail &&
		  write_file(bytes, prefix + tail, path), "restore valid assignments");
	sync = (RecoverySync) {
		.options = &options, .expectedSize = prefix + tail
	};
	check(pgsql_execute(target, "savepoint dispatch_facts") &&
		  pgsql_execute(target,
						"create unique index on dispatch_log.fixture (lower(id))"),
		  "change the target relation's stored class");
	check(!dispatch_run(&options) && sync.files == 0 &&
		  shared_load(&options.shared->assignedSeq) == 0,
		  "startup refuses changed target facts before syncing or publishing assignments");
	check(pgsql_execute(target, "rollback to savepoint dispatch_facts"),
		  "restore the keyed target fixture");
	close_fixture(&options);
}


typedef enum IndexCase
{
	INDEX_GAP, INDEX_BACKWARD, INDEX_TORN, INDEX_WATERMARK, INDEX_CUT
} IndexCase;


typedef struct IndexSync
{
	const DispatchRunOptions *options;
	unsigned int files;
	unsigned int stopAfter;
} IndexSync;


static bool
index_sync(const char *path, int fd, void *arg)
{
	IndexSync *sync = arg;
	if (!streq(path, sync->options->dirname) && ++sync->files == sync->stopAfter)
	{
		shared_store(&sync->options->shared->stop, 1);
	}
	return fsync(fd) == 0;
}


static void
damage_index(const char *dirname, IndexCase scenario)
{
	char path[MAXPGPATH];
	char *bytes = NULL;
	long size = 0;
	const size_t width = SPOOL_INDEX_RECORD_SIZE;
	sformat(path, sizeof(path), "%s/0000000000000001.idx", dirname);
	check(read_file(path, &bytes, &size) && size == 3 * width, "read fixture index");

	if (scenario == INDEX_GAP)
	{
		memcpy(bytes + width, bytes + 2 * width, width);
		size -= width;
	}
	else if (scenario == INDEX_BACKWARD)
	{
		SpoolIndexRecord record = { 0 };
		check(spool_index_decode(bytes + width, width, &record),
			  "read the original second index record");
		record.endLSN = end_lsn(1) - 1;
		record.finalLSN = record.endLSN - 1;
		spool_index_encode(&record, bytes + width);
	}
	else
	{
		size--;
	}
	check(write_file(bytes, size, path), "write fixture index damage");
	free(bytes);
}


static void
test_index(PGSQL *target, IndexCase scenario)
{
	char dirname[] = "/tmp/dispatch-index-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	unsigned int count = scenario == INDEX_CUT ? 5 : 3;
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, count,
											  FIXTURE_KEYED);
	IndexSync sync = { .options = &options };
	options.sync = index_sync;
	options.syncContext = &sync;
	shared_store(&options.shared->durableSeq, count);

	if (scenario == INDEX_WATERMARK)
	{
		shared_store(&options.shared->lowWaterMark, end_lsn(2));
		sync.stopAfter = 1;
	}
	else if (scenario == INDEX_CUT)
	{
		shared_store(&options.shared->cut, end_lsn(3));
		sync.stopAfter = 3;
	}
	else
	{
		damage_index(dirname, scenario);
		sync.stopAfter = scenario == INDEX_TORN ? 0 : 2;
	}

	bool ok = dispatch_run(&options);
	uint64_t published = shared_load(&options.shared->assignedSeq);
	switch (scenario)
	{
		case INDEX_GAP:
		{
			check(!ok && published <= 1, "a gap in the durable index blocks publication");
			break;
		}

		case INDEX_BACKWARD:
		{
			check(!ok && published <= 1, "a backward commit end blocks publication");
			break;
		}

		case INDEX_TORN:
		{
			check(!ok && published <= 2,
				  "a torn published index record fails the dispatcher");
			break;
		}

		case INDEX_WATERMARK:
		{
			DispatchLogReader reader = { 0 };
			SpoolAssignmentRecord record = { 0 };
			bool found = false;
			check(ok && published == 3 &&
				  dispatch_log_open(&reader, dirname, 1) &&
				  dispatch_log_next(&reader, published, &record, &found) &&
				  found && record.seq == 3 && record.endLSN == end_lsn(3),
				  "the dispatcher skips the index prefix at or below the watermark");
			dispatch_log_close(&reader);
			break;
		}

		case INDEX_CUT:
		{
			check(ok && published == 3 && sync.files == 3,
				  "the dispatcher flushes through the cut and leaves later records unpublished");
			break;
		}
	}
	close_fixture(&options);
}


static void
barrier_check(FollowShared *shared, bool ok, const char *what)
{
	if (!ok)
	{
		shared_store(&shared->stop, 1);
	}
	check(ok, what);
}


static bool
wait_for_assignment(FollowShared *shared, uint64_t seq)
{
	for (int attempt = 0; attempt < 500; attempt++)
	{
		if (shared_load(&shared->assignedSeq) >= seq)
		{
			return true;
		}
		if (shared_load(&shared->stop) != 0)
		{
			return false;
		}
		pg_usleep(10000L);
	}
	return false;
}


static SpoolAssignmentRecord
barrier_read(FollowShared *shared, DispatchLogReader *reader, uint64_t seq)
{
	SpoolAssignmentRecord record = { 0 };
	bool found = false;
	barrier_check(shared, dispatch_log_next(reader, seq, &record, &found) && found &&
				  record.seq == seq && record.endLSN == end_lsn(seq) && record.worker < 3,
				  "read the next published barrier fixture assignment");
	return record;
}


static void
run_until_assignment(const DispatchRunOptions *options, uint64_t seq, const char *what)
{
	FollowShared *shared = options->shared;
	shared_store(&shared->assignedSeq, 0);
	shared_store(&shared->stop, 0);
	pid_t observer = fork();
	check(observer >= 0, "start assignment observer");
	if (observer == 0)
	{
		bool published = wait_for_assignment(shared, seq);
		shared_store(&shared->stop, 1);
		_exit(published ? 0 : 1);
	}

	bool ok = dispatch_run(options);
	shared_store(&shared->stop, 1);
	int status = 0;
	check(waitpid(observer, &status, 0) == observer && WIFEXITED(status),
		  "assignment observer exited cleanly");
	check(ok && WEXITSTATUS(status) == 0, what);
}


static size_t
encode_assignments(const SpoolAssignmentRecord *records, size_t count, char *bytes)
{
	size_t size = 0;
	for (size_t i = 0; i < count; i++)
	{
		size_t width = spool_assignment_encode(&records[i], bytes + size);
		check(width > 0, "encode fixture assignments");
		size += width;
	}
	return size;
}


static void
test_rebuild_pending(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-rebuild-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 3,
											  FIXTURE_CONFLICT);
	FollowShared *shared = options.shared;
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/%s", dirname, LOG_FIRST_SEGMENT);
	SpoolAssignmentRecord records[] = {
		{ .seq = 1, .endLSN = end_lsn(1), .worker = 0 },
		{
			.seq = 2, .endLSN = end_lsn(2), .worker = 1, .waitCount = 1,
			.waits = {
				{ .worker = 0, .endLSN = end_lsn(1) }
			}
		}
	};
	char bytes[lengthof(records) * SPOOL_ASSIGNMENT_RECORD_MAX];
	size_t size = encode_assignments(records, lengthof(records), bytes);
	check(write_file(bytes, size, path) &&
		  facts_store(&catalog, 7, 0, FACT_KEYED, end_lsn(1)) &&
		  shared_publish(&shared->workers[0], end_lsn(1)), "set the recovery prefix");
	shared_store(&shared->durableSeq, 3);
	run_until_assignment(&options, 3,
						 "new work can be assigned while recovered normal work is pending");

	char *contents = NULL;
	long length = 0;
	check(read_file(path, &contents, &length) && length > size &&
		  memcmp(contents, bytes, size) == 0,
		  "rebuild keeps the recorded worker and waits");
	free(contents);

	DispatchLogReader reader = { 0 };
	check(dispatch_log_open(&reader, dirname, 1), "read the rebuilt assignment log");
	(void) barrier_read(shared, &reader, 1);
	(void) barrier_read(shared, &reader, 2);
	SpoolAssignmentRecord next = barrier_read(shared, &reader, 3);
	check(next.worker == 1 && next.waitCount == 0 && !next.barrier,
		  "new work follows the pending writer and skips the committed peer wait");
	dispatch_log_close(&reader);
	close_fixture(&options);
}


static void
test_rebuild_cuts(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-rebuild-cuts-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 4,
											  FIXTURE_CONFLICT);
	shared_store(&options.shared->durableSeq, 4);
	run_until_assignment(&options, 4, "dispatch the entire conflict fixture");

	char path[MAXPGPATH];
	char *expected = NULL;
	long expectedSize = 0;
	sformat(path, sizeof(path), "%s/%s", dirname, LOG_FIRST_SEGMENT);
	check(read_file(path, &expected, &expectedSize),
		  "read the uninterrupted assignment log");
	size_t prefixSize = 0;
	for (uint64_t cut = 1; cut <= 4; cut++)
	{
		SpoolAssignmentRecord record = { 0 };
		size_t width = 0;
		check(spool_assignment_decode(expected + prefixSize, expectedSize - prefixSize,
									  &record, &width) == SPOOL_FRAME_OK &&
			  record.seq == cut && width > 0, "find the next cut in the assignment log");
		prefixSize += width;
		check(write_file(expected, prefixSize, path), "cut the assignment log");
		run_until_assignment(&options, 4, "finish dispatch from each recorded prefix");

		char *actual = NULL;
		long actualSize = 0;
		check(read_file(path, &actual, &actualSize) && actualSize == expectedSize &&
			  memcmp(actual, expected, actualSize) == 0,
			  "rebuild matches uninterrupted assignments at every record cut");
		free(actual);
	}
	free(expected);
	close_fixture(&options);
}


static void
test_rebuild_wait_refusal(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-rebuild-wait-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 3,
											  FIXTURE_KEYED);

	/* The third assignment could omit its wait while the first was committed. */
	SpoolAssignmentRecord records[] = {
		{ .seq = 1, .endLSN = end_lsn(1) },
		{ .seq = 2, .endLSN = end_lsn(2) },
		{ .seq = 3, .endLSN = end_lsn(3), .worker = 1 }
	};
	char bytes[lengthof(records) * SPOOL_ASSIGNMENT_RECORD_MAX + 1];
	size_t size = encode_assignments(records, lengthof(records), bytes);
	bytes[size++] = 'A';
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/%s", dirname, LOG_FIRST_SEGMENT);
	check(write_file(bytes, size, path) &&
		  facts_store(&catalog, 7, 0, FACT_KEYED, end_lsn(1)),
		  "prepare a recovery prefix with a torn tail");
	IndexSync sync = { .options = &options };
	options.sync = index_sync;
	options.syncContext = &sync;
	shared_store(&options.shared->stop, 1);
	shared_store(&options.shared->durableSeq, 3);
	check(!dispatch_run(&options) && sync.files == 0 &&
		  shared_load(&options.shared->assignedSeq) == 0,
		  "rebuild refuses a missing wait after an origin rolls back");
	char *actual = NULL;
	long actualSize = 0;
	check(read_file(path, &actual, &actualSize) && actualSize == size &&
		  memcmp(actual, bytes, size) == 0,
		  "rebuild refuses an unsafe assignment before repairing the torn tail");
	free(actual);
	close_fixture(&options);
}


static void
test_rebuild_definition(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-rebuild-definition-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 3,
											  FIXTURE_DEFINITION);
	FollowShared *shared = options.shared;
	shared_store(&shared->durableSeq, 2);
	run_until_assignment(&options, 2, "establish the original relation definition");
	shared_store(&shared->lowWaterMark, end_lsn(2));
	shared_store(&shared->durableSeq, 3);
	run_until_assignment(&options, 3, "dispatch fresh DML after the definition change");

	DispatchLogReader reader = { 0 };
	check(dispatch_log_open(&reader, dirname, 1),
		  "read the definition fixture assignments");
	SpoolAssignmentRecord first = barrier_read(shared, &reader, 1);
	SpoolAssignmentRecord other = barrier_read(shared, &reader, 2);
	SpoolAssignmentRecord next = barrier_read(shared, &reader, 3);
	check(!first.barrier && !other.barrier && next.barrier,
		  "rebuild recognizes a definition change before the first fresh DML");
	dispatch_log_close(&reader);
	close_fixture(&options);
}


static void
observe_rebuilt_barrier(const DispatchRunOptions *options, bool committed)
{
	FollowShared *shared = options->shared;
	DispatchLogReader reader = { 0 };
	barrier_check(shared, wait_for_assignment(shared, 5) &&
				  dispatch_log_open(&reader, options->dirname, 1),
				  "publish the last barrier in the rebuilt run");
	for (uint64_t seq = 1; seq <= 4; seq++)
	{
		(void) barrier_read(shared, &reader, seq);
	}
	SpoolAssignmentRecord barrier = barrier_read(shared, &reader, 5);
	barrier_check(shared, barrier.barrier && barrier.worker == 2,
				  "rebuild keeps consecutive barriers on the recorded worker");

	if (!committed)
	{
		FollowWorkerProgress *worker = &shared->workers[2];
		barrier_check(shared, shared_publish(worker, end_lsn(4)),
					  "finish only the first barrier in the recovered run");
		for (int attempt = 0; attempt < 30; attempt++)
		{
			barrier_check(shared, shared_load(&shared->assignedSeq) == 5,
						  "rebuild blocks normal work behind the pending barrier");
			pg_usleep(10000L);
		}
		barrier_check(shared, shared_publish(worker, barrier.endLSN),
					  "finish the last barrier in the recovered run");
	}
	barrier_check(shared, wait_for_assignment(shared, 6),
				  "rebuild assigns normal work once the last barrier committed");
	SpoolAssignmentRecord next = barrier_read(shared, &reader, 6);
	barrier_check(shared, !next.barrier && next.worker == 0 && next.waitCount == 0,
				  "rebuild dispatches normal work with an empty map after the barrier");
	dispatch_log_close(&reader);
	shared_store(&shared->stop, 1);
}


static void
test_rebuild_barrier(PGSQL *target, uint64_t cut, bool committed)
{
	char dirname[] = "/tmp/dispatch-rebuild-barrier-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 6,
											  FIXTURE_BARRIERS);
	options.workerCount = 3;
	SpoolAssignmentRecord records[5] = { 0 };
	for (uint64_t seq = 1; seq <= lengthof(records); seq++)
	{
		records[seq - 1] = (SpoolAssignmentRecord) {
			.seq = seq, .endLSN = end_lsn(seq), .worker = Min(seq - 1, 2), .barrier =
				seq >= 4
		};
		if (seq >= 4)
		{
			records[seq - 1].waitCount = 2;
			records[seq - 1].waits[0] = (SpoolAssignmentWait) {
				.endLSN = end_lsn(1)
			};
			records[seq - 1].waits[1] =
				(SpoolAssignmentWait) {
				.worker = 1, .endLSN = end_lsn(2)
			};
		}
	}
	char bytes[lengthof(records) * SPOOL_ASSIGNMENT_RECORD_MAX];
	size_t size = encode_assignments(records, cut, bytes);
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/%s", dirname, LOG_FIRST_SEGMENT);
	check(write_file(bytes, size, path) &&
		  facts_store(&catalog, 7, 0, FACT_KEYED, end_lsn(1)), "set the barrier prefix");
	FollowShared *shared = options.shared;
	check(shared_publish(&shared->workers[0], end_lsn(1)) &&
		  shared_publish(&shared->workers[1], end_lsn(2)) &&
		  shared_publish(&shared->workers[2], end_lsn(committed ? 5 : cut - 1)),
		  "set the origins at the selected point in the barrier run");
	shared_store(&shared->lowWaterMark, end_lsn(3));
	shared_store(&shared->durableSeq, 6);

	pid_t observer = fork();
	check(observer >= 0, "start rebuilt barrier observer");
	if (observer == 0)
	{
		observe_rebuilt_barrier(&options, committed);
		_exit(0);
	}
	bool ok = dispatch_run(&options);
	shared_store(&shared->stop, 1);
	int status = 0;
	check(waitpid(observer, &status, 0) == observer && WIFEXITED(status) &&
		  WEXITSTATUS(status) == 0, "rebuilt barrier observer exited cleanly");
	check(ok, "dispatch from the rebuilt barrier prefix");
	close_fixture(&options);
}


static void
test_rebuild_mode(void)
{
	char dirname[] = "/tmp/dispatch-rebuild-mode-XXXXXX";
	check(mkdtemp(dirname) != NULL, "create mode fixture directory");
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", dirname);
	check(catalog_init(&catalog) &&
		  catalog_write_wal_workers(&catalog, 2, "performance", NULL, 0),
		  "store a performance setup with two WAL workers");
	StreamSpecs specs = {
		.sourceDB = &catalog, .walWorkers = 2, .slot.plugin = STREAM_PLUGIN_PGOUTPUT,
		.followMode = FOLLOW_MODE_PERFORMANCE
	};
	check(copydb_check_cdc_layout(&specs), "performance accepts a matching layout tag");
	FILE *errors = tmpfile();
	check(errors != NULL, "capture the resume refusal");
	log_set_fp(errors);
	specs.followMode = FOLLOW_MODE_SQLITE;
	bool accepted = copydb_check_cdc_layout(&specs);
	log_set_fp(NULL);
	rewind(errors);
	char line[1024];
	bool prefix = false;
	while (!prefix && fgets(line, sizeof(line), errors) != NULL)
	{
		prefix = strstr(line, "Refusing the work directory: it was started with "
							  "--follow-mode performance") != NULL;
	}
	check(fclose(errors) == 0 && !accepted && prefix,
		  "sqlite refuses a performance directory with two WAL workers");
	check(catalog_close(&catalog), "close the mode fixture catalog");
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(dirname, true), "remove the mode fixture directory");
}


static void
observe_barriers(const DispatchRunOptions *options)
{
	FollowShared *shared = options->shared;
	DispatchLogReader reader = { 0 };
	uint64_t workerEnd[3] = { 0 };
	barrier_check(shared, wait_for_assignment(shared, 3) &&
				  dispatch_log_open(&reader, options->dirname, 1),
				  "publish one normal assignment per worker before the barrier run");
	for (uint64_t seq = 1; seq <= 3; seq++)
	{
		SpoolAssignmentRecord normal = barrier_read(shared, &reader, seq);
		barrier_check(shared, !normal.barrier && normal.waitCount == 0 &&
					  workerEnd[normal.worker] == 0,
					  "three independent keys occupy three different workers");
		workerEnd[normal.worker] = normal.endLSN;
	}

	shared_store(&shared->durableSeq, 6);
	barrier_check(shared, wait_for_assignment(shared, 5),
				  "publish consecutive barriers before either barrier commits");

	SpoolAssignmentRecord first = barrier_read(shared, &reader, 4);
	SpoolAssignmentRecord last = barrier_read(shared, &reader, 5);
	barrier_check(shared, first.barrier && last.barrier && first.worker == last.worker,
				  "assign consecutive barriers to the same worker");
	SpoolAssignmentRecord barriers[] = { first, last };
	for (size_t i = 0; i < lengthof(barriers); i++)
	{
		const SpoolAssignmentRecord *record = &barriers[i];
		bool complete = record->waitCount == 2;
		for (unsigned int wait = 0; wait < record->waitCount; wait++)
		{
			unsigned int worker = record->waits[wait].worker;
			complete = complete && worker < 3 && worker != record->worker &&
					   record->waits[wait].endLSN == workerEnd[worker];
		}
		barrier_check(shared, complete, "each barrier waits for every prior peer worker");
	}

	for (unsigned int worker = 0; worker < 3; worker++)
	{
		barrier_check(shared, shared_publish(&shared->workers[worker], workerEnd[worker]),
					  "commit the prior normal work");
	}
	FollowWorkerProgress *worker = &shared->workers[first.worker];
	barrier_check(shared, shared_publish(worker, first.endLSN),
				  "commit the first barrier");
	for (int attempt = 0; attempt < 20; attempt++)
	{
		barrier_check(shared, shared_load(&shared->assignedSeq) == 5,
					  "normal work waits for the last barrier to commit");
		pg_usleep(10000L);
	}
	barrier_check(shared, shared_publish(worker, last.endLSN) &&
				  wait_for_assignment(shared, 6),
				  "resume dispatch after the last barrier");
	SpoolAssignmentRecord normal = barrier_read(shared, &reader, 6);
	barrier_check(shared, !normal.barrier && normal.worker == 0 && normal.waitCount == 0,
				  "post-barrier dispatch starts with no earlier affinity or wait");
	dispatch_log_close(&reader);
	shared_store(&shared->stop, 1);
}


static void
test_barriers(PGSQL *target)
{
	char dirname[] = "/tmp/dispatch-barriers-XXXXXX";
	DatabaseCatalog catalog = { 0 };
	DispatchRunOptions options = open_fixture(dirname, &catalog, target, 6,
											  FIXTURE_BARRIERS);
	options.workerCount = 3;
	shared_store(&options.shared->durableSeq, 3);

	pid_t observer = fork();
	check(observer >= 0, "start barrier progress observer");
	if (observer == 0)
	{
		observe_barriers(&options);
		_exit(0);
	}

	bool ok = dispatch_run(&options);
	shared_store(&options.shared->stop, 1);
	int status = 0;
	check(waitpid(observer, &status, 0) == observer && WIFEXITED(status) &&
		  WEXITSTATUS(status) == 0, "barrier progress observer exited cleanly");
	check(ok, "run dispatcher through the barrier fixture");
	close_fixture(&options);
}


int
main(int argc, char **argv)
{
	init_ps_buffer(argc, argv);
	alarm(30);
	PGSQL target = { 0 };
	char *uri = NULL;
	check(get_env_dup(PGCOPYDB_TARGET_PGURI, &uri) &&
		  pgsql_init(&target, uri, PGSQL_CONN_TARGET) && pgsql_begin(&target) &&
		  pgsql_execute(&target, "create schema dispatch_log") &&
		  pgsql_execute(&target,
						"create table dispatch_log.fixture (id text primary key)") &&
		  pgsql_execute(&target, "create table dispatch_log.other (id text primary key)"),
		  "create the keyed target fixture");

	test_batches(&target, false);
	test_batches(&target, true);
	test_recovery(&target);
	test_index(&target, INDEX_GAP);
	test_index(&target, INDEX_BACKWARD);
	test_index(&target, INDEX_TORN);
	test_index(&target, INDEX_WATERMARK);
	test_index(&target, INDEX_CUT);
	test_barriers(&target);
	test_rebuild_pending(&target);
	test_rebuild_cuts(&target);
	test_rebuild_wait_refusal(&target);
	test_rebuild_definition(&target);
	test_rebuild_barrier(&target, 5, false);
	test_rebuild_barrier(&target, 4, false);
	test_rebuild_barrier(&target, 5, true);
	test_rebuild_mode();
	check(pgsql_rollback(&target), "roll back the dispatcher target fixtures");
	free(uri);
	puts("PASS: log");
	return 0;
}
