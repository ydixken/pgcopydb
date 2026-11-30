#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "file_utils.h"
#include "ld_stream.h"

#define WORKERS 3


static void
check(bool ok, const char *message)
{
	if (!ok)
	{
		printf("FAIL: %s\n", message);
		exit(EXIT_FAILURE);
	}
}


static bool
matches(const FollowCheckpoint *checkpoint, uint64_t w,
		uint64_t first, uint64_t second, uint64_t idle)
{
	return checkpoint->lowWaterMark == w && checkpoint->required[0] == first &&
		   checkpoint->required[1] == second && checkpoint->required[2] == idle;
}


static void
test_cut(void)
{
	const struct
	{
		const char *description;
		uint64_t endpos;
		uint64_t priorCut;
		uint64_t generation;
		FollowWorkerProgress progress[WORKERS];
		FollowCutDecision decision;
		uint64_t expected;
	}
	cases[] = {
		{
			"cut preserves a commit already applied above endpos", 25, 0, 2,
			{
				{ .progress = 50, .holdGeneration = 2 },
				{ .progress = 30, .holdGeneration = 2 },
				{ .progress = 10, .holdGeneration = 2 }
			}, FOLLOW_CUT_PUBLISH, 50
		},
		{
			"cut waits for every worker to acknowledge this hold", 70, 50, 2,
			{
				{ .progress = 50, .holdGeneration = 2 },
				{ .progress = 30, .holdGeneration = 1 },
				{ .progress = 10, .holdGeneration = 2 }
			}, FOLLOW_CUT_WAIT, 0
		},
		{
			"an acknowledgement for a different generation cannot fix a cut", 70, 50, 2,
			{
				{ .progress = 50, .holdGeneration = 2 },
				{ .progress = 30, .holdGeneration = 3 },
				{ .progress = 10, .holdGeneration = 2 }
			}, FOLLOW_CUT_WAIT, 0
		},
		{
			"cut waits for every worker origin", 70, 50, 2,
			{
				{ .progress = 50, .holdGeneration = 2 },
				{ .progress = 30, .holdGeneration = 2 },
				{ .holdGeneration = 2 }
			}, FOLLOW_CUT_WAIT, 0
		},
		{
			"raised endpos can raise the cut after the next hold", 70, 50, 3,
			{
				{ .progress = 50, .holdGeneration = 3 },
				{ .progress = 30, .holdGeneration = 3 },
				{ .progress = 10, .holdGeneration = 3 }
			}, FOLLOW_CUT_PUBLISH, 70
		},
		{
			"lowering an obsolete cut requires a fresh worker cohort", 25, 70, 4,
			{
				{ .progress = 50, .holdGeneration = 4 },
				{ .progress = 30, .holdGeneration = 4 },
				{ .progress = 10, .holdGeneration = 4 }
			}, FOLLOW_CUT_RESTART, 0
		},
		{
			"lowered endpos preserves the cut when a worker already committed it", 25, 70,
			4,
			{
				{ .progress = 70, .holdGeneration = 4 },
				{ .progress = 30, .holdGeneration = 4 },
				{ .progress = 10, .holdGeneration = 4 }
			}, FOLLOW_CUT_PUBLISH, 70
		},
		{
			"unset endpos cannot fix a cut", 0, 0, 2,
			{
				{ .progress = 50, .holdGeneration = 2 },
				{ .progress = 30, .holdGeneration = 2 },
				{ .progress = 10, .holdGeneration = 2 }
			}, FOLLOW_CUT_WAIT, 0
		},
		{
			"an inactive hold cannot fix a cut", 25, 0, 0,
			{
				{ .progress = 50 }, { .progress = 30 }, { .progress = 10 }
			},
			FOLLOW_CUT_WAIT, 0
		}
	};
	for (size_t i = 0; i < lengthof(cases); i++)
	{
		uint64_t cut = 91;
		FollowCutDecision decision = follow_cut_decide(cases[i].endpos, cases[i].priorCut,
													   cases[i].generation,
													   cases[i].progress,
													   WORKERS, &cut);
		check(decision == cases[i].decision &&
			  cut == (decision == FOLLOW_CUT_PUBLISH ? cases[i].expected : 91),
			  cases[i].description);
	}

	check(follow_cut_confirm(70, 70, 64, 50, 0, NULL) == 64,
		  "use the start of the COMMIT record containing the cut");
	check(follow_cut_confirm(70, 70, 70, 50, 0, NULL) == 70,
		  "use the cut when receive confirms the exact boundary");
	SpoolIndexRecord next = { .seq = 4, .endLSN = 75, .finalLSN = 64 };
	check(follow_cut_confirm(70, 70, 70, 50, 0, &next) == 64,
		  "prefetched commit above the cut protects its start from confirmation");
	check(follow_cut_confirm(70, 70, 64, 70, 0, NULL) == 70,
		  "confirm never falls below the completed prefix");
	check(follow_cut_confirm(70, 40, 35, 70, 0, NULL) == 70,
		  "use a fully applied transaction boundary above receive done");
	check(follow_cut_confirm(70, 40, 35, 50, 0, NULL) == 0,
		  "receive completion below a retained cut needs more WAL coverage");
	check(follow_cut_confirm(70, 40, 35, 50, 70, NULL) == 70 &&
		  follow_cut_confirm(70, 40, 35, 50, 69, NULL) == 0,
		  "only an exact prior finish confirms a retained cut in a WAL gap");
	check(follow_cut_confirm(70, 70, 0, 50, 0, NULL) == 0 &&
		  follow_cut_confirm(70, 70, 71, 50, 0, NULL) == 0,
		  "a receive confirm must exist at or below the cut");
}


/* Worker 1 owns the last assignment in the first segment. */
static void
write_segments(const char *dirname)
{
	const unsigned int owner[] = { 0, 1, 0, 0, 0, 1 };
	SpoolWriter spool = { 0 };
	check(spool_writer_open(&spool, dirname, 7, 1, 0, SPOOL_HEADER_SIZE, 0),
		  "open checkpoint spool");

	char bytes[2 * SPOOL_ASSIGNMENT_RECORD_MAX];
	size_t size = 0;

	for (unsigned int i = 0; i < 6; i++)
	{
		uint64_t seq = i + 1;
		uint64_t end = 20 + 10 * i;
		char begin[46] = { 'w', [25] = 'B', [33] = end - 1, [45] = seq };
		char change[26] = { 'w', [25] = 'I' };
		char commit[51] = { 'w', [8] = end, [25] = 'C', [34] = end - 1, [42] = end };
		SpoolAssignmentRecord record = { .seq = seq, .endLSN = end, .worker = owner[i] };
		size_t length = spool_assignment_encode(&record, bytes + size);

		check(length > 0 && spool_writer_message(&spool, begin, sizeof(begin)) &&
			  spool_writer_message(&spool, change, sizeof(change)) &&
			  spool_writer_message(&spool, commit, sizeof(commit)),
			  "write checkpoint WAL");
		size += length;

		if (i % 2 == 1)
		{
			char path[MAXPGPATH];
			sformat(path, sizeof(path), "%s/%016" PRIX64 ".asg", dirname, seq - 1);
			check(spool_writer_flush(&spool) && write_file(bytes, size, path) &&
				  (i == 5 || spool_writer_rotate(&spool)), "seal checkpoint segment");
			size = 0;
		}
	}
	spool_writer_close(&spool);
}


static void
test_torn_start(const char *dirname)
{
	char first[MAXPGPATH], second[MAXPGPATH], index[MAXPGPATH], relations[MAXPGPATH];
	sformat(first, sizeof(first), "%s/0000000000000001.seg", dirname);
	sformat(second, sizeof(second), "%s/0000000000000002.seg", dirname);
	sformat(index, sizeof(index), "%s/0000000000000001.idx", dirname);
	sformat(relations, sizeof(relations), "%s/" SPOOL_RELATION_LOG, dirname);
	FollowCheckpointCursor cursor = { 0 };
	check(write_file("x", 1, first) && follow_checkpoint_open(&cursor, dirname, 10),
		  "permit receiver recovery of a torn initial segment without an index");
	follow_checkpoint_close(&cursor);
	check(write_file("", 0, index) && write_file("", 0, relations) &&
		  follow_checkpoint_open(&cursor, dirname, 10),
		  "permit receiver recovery with an empty first index and empty relation log");
	follow_checkpoint_close(&cursor);
	check(unlink(index) == 0 && write_file("r", 1, relations) &&
		  !follow_checkpoint_open(&cursor, dirname, 10),
		  "relation bytes prevent recovery of a torn initial segment");
	follow_checkpoint_close(&cursor);
	check(unlink(relations) == 0 && rename(first, second) == 0 &&
		  !follow_checkpoint_open(&cursor, dirname, 10),
		  "a torn later segment cannot be mistaken for a new spool");
	follow_checkpoint_close(&cursor);
	char *bytes = NULL;
	long size = 0;
	check(read_file(second, &bytes, &size) && size == 1 && bytes[0] == 'x',
		  "checkpoint preflight preserves the receiver's files");
	free(bytes);
	check(unlink(second) == 0, "clear torn segment fixture");

	SpoolHeader header = { .firstSeq = 1, .systemId = 7, .timeline = 1 };
	char raw[SPOOL_HEADER_SIZE];
	spool_header_encode(&header, raw);
	uint32_t version = htonl(SPOOL_FORMAT_VERSION + 1);
	memcpy(raw + 4, &version, sizeof(version));
	uint32_t crc = htonl(spool_crc32c(raw, sizeof(raw) - sizeof(crc)));
	memcpy(raw + sizeof(raw) - sizeof(crc), &crc, sizeof(crc));
	check(write_file(raw, sizeof(raw), first) && !follow_checkpoint_open(&cursor, dirname,
																		 10),
		  "a checksummed unsupported header refuses resume even without an index");
	follow_checkpoint_close(&cursor);
	check(unlink(first) == 0, "clear unknown format fixture");
}


static int
count_commits(void *arg)
{
	int *count = arg;
	++(*count);
	return 0;
}


static void
test_legacy(const char *dirname)
{
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/legacy.db", dirname);
	sqlite3 *db = NULL;
	check(sqlite3_open(catalog.dbfile, &db) == SQLITE_OK &&
		  sqlite3_exec(db,
					   "create table sentinel(id integer primary key, startpos pg_lsn,"
					   "endpos pg_lsn, apply integer, write_lsn pg_lsn, flush_lsn pg_lsn,"
					   "replay_lsn pg_lsn)", NULL, NULL, NULL) == SQLITE_OK,
		  "create pre-checkpoint sentinel schema");

	const struct
	{
		const char *sql;
		bool valid;
	}
	cases[] = {
		{ "delete from sentinel", false },
		{ "insert into sentinel values(1,'0/A','0/0',0,'0/0','0/0',NULL)", false },
		{ "update sentinel set replay_lsn='broken'", false },
		{ "update sentinel set replay_lsn='0/3C'", false },
		{ "update sentinel set replay_lsn='0/0'", true }
	};
	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++)
	{
		FollowCheckpoint disk = { 0 };
		check(sqlite3_exec(db, cases[i].sql, NULL, NULL, NULL) == SQLITE_OK &&
			  catalog_open_readonly(&catalog), "open read-only legacy fixture");
		bool valid = sentinel_get_checkpoint(&catalog, WORKERS, &disk);
		check(valid == cases[i].valid && (!valid || matches(&disk, 0, 0, 0, 0)),
			  "only an explicit zero legacy replay LSN permits bootstrap without a proof");
		check(catalog_close(&catalog), "close read-only legacy fixture");
	}
	check(sqlite3_exec(db, "alter table sentinel add column required_origins blob;"
						   "update sentinel set replay_lsn='0/3C'", NULL, NULL, NULL) ==
		  SQLITE_OK, "add checkpoint proof column");
	const char *proofs[] = {
		"NULL", "zeroblob(8)", "zeroblob(24)", "'123456781234567812345678'",
		"x'000000000000003C000000000000001E000000000000003D'",
		"x'000000000000000A000000000000001E000000000000000A'"
	};
	for (size_t i = 0; i < lengthof(proofs); i++)
	{
		char query[128] = { 0 };
		FollowCheckpoint disk = { 0 };
		sformat(query, sizeof(query), "update sentinel set required_origins=%s",
				proofs[i]);
		check(sqlite3_exec(db, query, NULL, NULL, NULL) == SQLITE_OK &&
			  catalog_open_readonly(&catalog), "open malformed proof fixture");
		check(!sentinel_get_checkpoint(&catalog, WORKERS, &disk),
			  "a positive checkpoint requires the complete matching origin vector");
		check(catalog_close(&catalog), "close malformed proof fixture");
	}
	check(sqlite3_exec(db, "update sentinel set required_origins="
						   "x'000000000000003C000000000000001E000000000000000A'",
					   NULL, NULL, NULL) == SQLITE_OK && catalog_open_readonly(&catalog),
		  "open canonical checkpoint proof fixture");
	FollowCheckpoint disk = { 0 };
	check(sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 60, 60, 30,
																	   10) &&
		  !sentinel_get_checkpoint(&catalog, WORKERS - 1, &disk),
		  "the stored vector contains exactly one network-order LSN per worker");
	check(catalog_close(&catalog) && sqlite3_close(db) == SQLITE_OK,
		  "close proof fixture");
}


static void
test_failed_walk(const char *dirname)
{
	char path[MAXPGPATH];
	char *original = NULL;
	long length = 0;
	sformat(path, sizeof(path), "%s/0000000000000003.asg", dirname);
	check(read_file(path, &original, &length), "read the retained assignment pair");

	char broken[2 * SPOOL_ASSIGNMENT_RECORD_MAX];
	SpoolAssignmentRecord first = { .seq = 3, .endLSN = 40 };
	SpoolAssignmentRecord wrong = { .seq = 4, .endLSN = 51 };
	size_t size = spool_assignment_encode(&first, broken);
	check(size > 0, "encode the valid first assignment");
	size_t next = spool_assignment_encode(&wrong, broken + size);
	check(next > 0 && size + next == (size_t) length &&
		  write_file(broken, size + next, path),
		  "write an assignment with a mismatched commit LSN");

	FollowCheckpoint checkpoint = { .lowWaterMark = 30, .required = { 20, 30, 10 } };
	FollowWorkerProgress progress[WORKERS] = {
		{ .progress = 60 }, { .progress = 70 }, { .progress = 10 }
	};
	FollowCheckpointCursor cursor = { 0 };
	check(follow_checkpoint_open(&cursor, dirname, checkpoint.lowWaterMark) &&
		  !follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 6) &&
		  matches(&checkpoint, 30, 20, 30, 10),
		  "a bad published assignment discards the entire failed checkpoint poll");
	check(write_file(original, length, path), "restore the valid assignment pair");
	free(original);
	check(!follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 6) &&
		  matches(&checkpoint, 30, 20, 30, 10),
		  "a failed cursor cannot skip the corrupt assignment on a later poll");
	follow_checkpoint_close(&cursor);
	check(follow_checkpoint_open(&cursor, dirname, checkpoint.lowWaterMark) &&
		  follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 6) &&
		  matches(&checkpoint, 70, 60, 70, 10),
		  "reopen at the preserved checkpoint and traverse the repaired assignments");
	follow_checkpoint_close(&cursor);
}


int
main(void)
{
	char dirname[] = "/tmp/checkpoint-XXXXXX";
	test_cut();
	check(mkdtemp(dirname) != NULL, "create checkpoint fixture directory");
	test_legacy(dirname);
	test_torn_start(dirname);

	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	FollowWorkerProgress progress[WORKERS] = { 0 };
	FollowCheckpoint checkpoint = { 0 };
	FollowCheckpoint disk = { 0 };
	FollowCheckpointCursor cursor = { 0 };
	bool stored = false;
	bool covered = false;
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", dirname);
	check(catalog_init(&catalog) && sentinel_setup(&catalog, 10, 0, false),
		  "initialize checkpoint catalog");
	check(sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 0, 0, 0, 0),
		  "a new sentinel has no checkpoint");

	for (unsigned int i = 0; i < WORKERS; i++)
	{
		progress[i].progress = 10;
	}
	for (unsigned int i = 0; i < WORKERS; i++)
	{
		progress[i].progress = 0;
		check(!follow_checkpoint_start(&checkpoint, progress, WORKERS) &&
			  matches(&checkpoint, 0, 0, 0, 0), "every origin must publish before W");
		progress[i].progress = 10;
	}
	progress[0].progress = 20;
	check(!follow_checkpoint_start(&checkpoint, progress, WORKERS),
		  "unequal fresh origins have no common baseline");
	progress[0].progress = 10;
	check(follow_checkpoint_start(&checkpoint, progress, WORKERS) &&
		  matches(&checkpoint, 10, 10, 10, 10) &&
		  sentinel_store_checkpoint(&catalog, WORKERS, &checkpoint, &stored) && stored &&
		  sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 10, 10, 10,
																	   10),
		  "seed W and all required origins from the common baseline");

	check(follow_checkpoint_open(&cursor, dirname, checkpoint.lowWaterMark) &&
		  follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 0) &&
		  matches(&checkpoint, 10, 10, 10, 10),
		  "an empty spool can wait for its first published assignment");
	check(follow_checkpoint_cover_cut(&cursor, 10, 0, &covered) && covered,
		  "the common origin covers an empty bootstrap cut");
	write_segments(dirname);
	char firstSidecar[MAXPGPATH];
	char *firstAssignments = NULL;
	long assignmentBytes = 0;
	sformat(firstSidecar, sizeof(firstSidecar), "%s/0000000000000001.asg", dirname);
	check(read_file(firstSidecar, &firstAssignments, &assignmentBytes) &&
		  assignmentBytes == 2 * (SPOOL_ASSIGNMENT_HEADER_SIZE + 4) &&
		  truncate(firstSidecar, assignmentBytes / 2) == 0,
		  "leave the second durable index record unassigned");
	progress[0].progress = 20;
	check(follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 1) &&
		  matches(&checkpoint, 20, 20, 10, 10),
		  "an idle worker does not hold the applied prefix");
	check(follow_checkpoint_cover_cut(&cursor, 30, 6, &covered) && !covered,
		  "finish waits for an eligible index record without a published assignment");
	check(follow_checkpoint_cover_cut(&cursor, 29, 6, &covered) && covered,
		  "finish can ignore an unassigned index record strictly above the cut");
	check(write_file(firstAssignments, assignmentBytes, firstSidecar),
		  "make the second assignment available after cut coverage checks");
	free(firstAssignments);
	progress[0].progress = 60;
	check(follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 3) &&
		  matches(&checkpoint, 20, 20, 10, 10),
		  "a later commit on the first worker cannot cross the second worker's hole");
	check(follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 3) &&
		  matches(&checkpoint, 20, 20, 10, 10),
		  "polling an unfilled hole leaves the prefix in place");
	check(follow_checkpoint_cover_cut(&cursor, 30, 6, &covered) && !covered,
		  "finish waits for the worker that owns an eligible assignment");
	progress[1].progress = 70;
	check(follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 3) &&
		  matches(&checkpoint, 40, 40, 30, 10),
		  "retry the blocked assignment and stop at the published assignment bound");
	follow_checkpoint_close(&cursor);

	check(follow_checkpoint_open(&cursor, dirname, checkpoint.lowWaterMark) &&
		  follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 3) &&
		  matches(&checkpoint, 40, 40, 30, 10),
		  "a resumed cursor preserves a checkpoint at the publication boundary");
	check(sentinel_store_checkpoint(&catalog, WORKERS, &checkpoint, &stored) && stored,
		  "save prefix before testing commit failure");
	check(follow_checkpoint_walk(&cursor, &checkpoint, progress, WORKERS, 5) &&
		  matches(&checkpoint, 60, 60, 30, 10),
		  "an idle origin permits W to advance and keeps its baseline");
	check(follow_checkpoint_cover_cut(&cursor, 60, 6, &covered) && covered,
		  "finish permits a committed record exactly at the cut");
	follow_checkpoint_close(&cursor);

	/* A deferred foreign key makes COMMIT fail with the transaction still open. */
	check(sqlite3_exec(catalog.db, "pragma foreign_keys=on;"
								   "create table checkpoint_parent(id integer primary key);"
								   "create table checkpoint_child(id references checkpoint_parent(id)"
								   " deferrable initially deferred);"
								   "create trigger reject_checkpoint after update on sentinel "
								   "begin insert into checkpoint_child values(1); end",
					   NULL, NULL, NULL) == SQLITE_OK,
		  "install checkpoint commit failure");
	check(!sentinel_store_checkpoint(&catalog, WORKERS, &checkpoint, &stored) &&
		  sqlite3_get_autocommit(catalog.db),
		  "a failed checkpoint commit rolls back its open transaction");
	check(sqlite3_exec(catalog.db, "drop trigger reject_checkpoint", NULL, NULL, NULL) ==
		  SQLITE_OK,
		  "remove checkpoint commit failure");
	check(catalog_close(&catalog) && catalog_open(&catalog) &&
		  sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 40, 40, 30,
																	   10),
		  "a failed checkpoint leaves the entire previous prefix on disk");

	const uint64_t limits[] = { 50, 60 };
	CopyDBSentinel sentinel = { 0 };
	for (size_t i = 0; i < lengthof(limits); i++)
	{
		stored = true;
		check(sentinel_update_endpos(&catalog, limits[i]) &&
			  sentinel_store_checkpoint(&catalog, WORKERS, &checkpoint, &stored) &&
			  !stored &&
			  sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 40, 40,
																		   30, 10),
			  "an unfinished run holds both the replay LSN and its proof below endpos");
		check(sentinel_get(&catalog, &sentinel) && sentinel.endpos == limits[i] &&
			  sentinel.replay_lsn == 40,
			  "read the held replay LSN through the public sentinel");
	}
	check(sentinel_update_endpos(&catalog, 0), "clear fixture endpos");
	int commits = 0;
	sqlite3_commit_hook(catalog.db, count_commits, &commits);
	check(sentinel_store_checkpoint(&catalog, WORKERS, &checkpoint, &stored) && stored &&
		  commits == 1,
		  "persist the replay LSN and all required origins in one commit");
	sqlite3_commit_hook(catalog.db, NULL, NULL);

	check(catalog_close(&catalog) && catalog_open(&catalog) &&
		  sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 60, 60, 30,
																	   10) &&
		  sentinel_get(&catalog, &sentinel) && sentinel.replay_lsn == 60,
		  "reopen the complete prefix through W");

	FollowCheckpoint staleWrites[] = {
		{ .lowWaterMark = 59, .required = { 59, 30, 10 } },
		{ .lowWaterMark = 60, .required = { 60, 31, 10 } },
		{ .lowWaterMark = 70, .required = { 59, 70, 10 } }
	};
	for (size_t i = 0; i < lengthof(staleWrites); i++)
	{
		check(!sentinel_store_checkpoint(&catalog, WORKERS, &staleWrites[i], &stored) &&
			  sentinel_get_checkpoint(&catalog, WORKERS, &disk) && matches(&disk, 60, 60,
																		   30, 10),
			  "preserve W and every floor on conflicting or regressing checkpoint writes");
	}

	char sidecar[MAXPGPATH], savedSidecar[MAXPGPATH];
	sformat(sidecar, sizeof(sidecar), "%s/0000000000000001.asg", dirname);
	sformat(savedSidecar, sizeof(savedSidecar), "%s/saved-assignment", dirname);
	check(link(sidecar, savedSidecar) == 0,
		  "retain the sidecar for an interrupted cleanup");
	uint64_t files = 0, bytes = 0;
	check(spool_cleanup(dirname, disk.lowWaterMark, false, &files, &bytes) &&
		  files > 0 && bytes > 0, "prune the segment containing worker one's assignment");
	char path[MAXPGPATH];
	sformat(path, sizeof(path), "%s/0000000000000001.idx", dirname);
	check(access(path, F_OK) == -1 && errno == ENOENT, "the first index has been pruned");
	check(link(savedSidecar, sidecar) == 0 || errno == EEXIST,
		  "leave the old assignment sidecar beside the pruned index");
	uint64_t bound = 0;
	check(dispatch_checkpoint_bound(dirname, disk.lowWaterMark, WORKERS, &bound) &&
		  bound == 6,
		  "recover the retained assignments after cleanup leaves an old sidecar");

	FollowCheckpoint orphan = { .lowWaterMark = 60 };
	check(!follow_checkpoint_start(&orphan, progress, WORKERS),
		  "a positive stored W without an origin proof cannot resume");

	FollowCheckpoint stale = { .lowWaterMark = 10, .required = { 10, 10, 10 } };
	bool opened = follow_checkpoint_open(&cursor, dirname, stale.lowWaterMark);
	check(!opened || !follow_checkpoint_walk(&cursor, &stale, progress, WORKERS, 6),
		  "a retained spool that starts beyond the required W is an error");
	follow_checkpoint_close(&cursor);
	for (unsigned int i = 0; i < WORKERS; i++)
	{
		uint64_t saved = progress[i].progress;
		progress[i].progress = 0;
		check(!follow_checkpoint_start(&disk, progress, WORKERS),
			  "resume waits for each stored worker to publish");
		progress[i].progress = saved;
	}

	progress[1].progress = 29;
	check(!follow_checkpoint_start(&disk, progress, WORKERS) && matches(&disk, 60, 60, 30,
																		10),
		  "one restored origin below its pruned assignment refuses resume despite another at W");
	progress[0].progress = 59;
	check(!follow_checkpoint_start(&disk, progress, WORKERS),
		  "refuse when every published origin is below stored W");
	progress[0].progress = 60;
	progress[1].progress = 30;
	check(follow_checkpoint_start(&disk, progress, WORKERS) && matches(&disk, 60, 60, 30,
																	   10),
		  "origins at their own required positions can resume after pruning");
	test_failed_walk(dirname);
	progress[1].progress = 70;
	FollowCheckpoint finished = disk;
	check(follow_checkpoint_open(&cursor, dirname, finished.lowWaterMark) &&
		  !follow_checkpoint_cover_cut(&cursor, 60, 3, &covered),
		  "finish refuses a retained segment ahead of the durable index bound");
	follow_checkpoint_close(&cursor);
	check(follow_checkpoint_open(&cursor, dirname, finished.lowWaterMark) &&
		  follow_checkpoint_walk(&cursor, &finished, progress, WORKERS, 6) &&
		  matches(&finished, 70, 60, 70, 10) &&
		  !follow_checkpoint_cover_cut(&cursor, 80, 7, &covered),
		  "finish refuses a missing durable index record before writing the marker");
	follow_checkpoint_close(&cursor);
	sformat(path, sizeof(path), "%s/0000000000000005.idx", dirname);
	check(unlink(path) == 0 && !dispatch_checkpoint_bound(dirname, disk.lowWaterMark,
														  WORKERS, &bound),
		  "a missing index for an assignment above W refuses recovery");
	check(catalog_close(&catalog), "close checkpoint fixture catalog");
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(dirname, true), "remove checkpoint fixture");
	puts("PASS: w");
	return 0;
}
