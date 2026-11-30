#include <stdio.h>
#include <stdlib.h>

#include "file_utils.h"
#include "ld_stream.h"
#include "signals.h"


static void
check(bool ok, const char *message)
{
	if (!ok)
	{
		printf("FAIL: %s\n", message);
		exit(EXIT_FAILURE);
	}
}


static void
exec_sql(DatabaseCatalog *catalog, const char *sql)
{
	check(sqlite3_exec(catalog->db, sql, NULL, NULL, NULL) == SQLITE_OK, sql);
}


static bool
matches(DatabaseCatalog *catalog, const FollowCheckpoint *expected, uint64_t endpos)
{
	FollowCheckpoint disk = { 0 };
	return sqlite3_get_autocommit(catalog->db) &&
		   sentinel_get_checkpoint(catalog, 2, &disk) &&
		   disk.lowWaterMark == expected->lowWaterMark &&
		   disk.required[0] == expected->required[0] &&
		   disk.required[1] == expected->required[1] &&
		   stream_apply_marker_at_endpos(catalog, endpos);
}


static int
stop_at_commit(unsigned int event, void *context, void *statement, void *sql)
{
	if (streq((const char *) sql, "COMMIT"))
	{
		bool *deferred = context;
		*deferred = raise(SIGTERM) == 0 && get_current_signal(0) == 0;
	}
	return 0;
}


int
main(void)
{
	char dirname[] = "/tmp/terminal-XXXXXX";
	check(mkdtemp(dirname) != NULL, "create terminal fixture directory");
	DatabaseCatalog catalog = { .type = DATABASE_CATALOG_TYPE_SOURCE };
	sformat(catalog.dbfile, sizeof(catalog.dbfile), "%s/source.db", dirname);
	check(catalog_init(&catalog) && sentinel_setup(&catalog, 100, 80, false),
		  "initialize terminal fixture");

	FollowCheckpoint first = { .lowWaterMark = 100, .required = { 100, 100 } };
	FollowCheckpoint quiet = { .lowWaterMark = 120, .required = { 120, 110 } };
	FollowCheckpoint crossing = { .lowWaterMark = 160, .required = { 160, 140 } };
	PipelineStateEntry apply = { 0 };
	bool committed = false, stored = true;
	check(pipeline_state_get(&catalog, "apply", &apply) && apply.process_name[0] ==
		  '\0' &&
		  sentinel_store_checkpoint(&catalog, 2, &first, &stored) && !stored &&
		  sentinel_finish_checkpoint(&catalog, 2, &first, 80, &committed) && committed &&
		  matches(&catalog, &first, 80),
		  "finish a held bootstrap with no apply row");

	check(sentinel_update_endpos(&catalog, 140) &&
		  sentinel_finish_checkpoint(&catalog, 2, &quiet, 80, &committed) && !committed &&
		  matches(&catalog, &first, 80) && !stream_apply_marker_at_endpos(&catalog, 140),
		  "a changed endpos preserves the checkpoint and marker");

	exec_sql(&catalog, "update sentinel set endpos = null");
	check(sentinel_finish_checkpoint(&catalog, 2, &quiet, 140, &committed) &&
		  !committed &&
		  matches(&catalog, &first, 80), "an unset endpos never writes a completion");
	exec_sql(&catalog, "update sentinel set endpos = '0/8c'");
	check(pipeline_state_start(&catalog, "apply", first.lowWaterMark) &&
		  sentinel_finish_checkpoint(&catalog, 2, &quiet, 140, &committed) && committed &&
		  matches(&catalog, &quiet, 140) && pipeline_state_get(&catalog, "apply",
															   &apply) &&
		  apply.run_start_lsn == first.lowWaterMark,
		  "quiet finish stores exact endpos and preserves the last applied floors");

	check(sentinel_update_endpos(&catalog, 130) &&
		  sentinel_store_checkpoint(&catalog, 2, &crossing, &stored) && !stored,
		  "hold the unfinished checkpoint across endpos");

	exec_sql(&catalog, "create trigger reject_marker before update on pipeline_state "
					   "when new.process_name = 'apply' begin select raise(ignore); end");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  !committed && matches(&catalog, &quiet, 140),
		  "a zero-row marker rolls back the checkpoint");
	exec_sql(&catalog, "drop trigger reject_marker");

	exec_sql(&catalog, "create trigger reject_checkpoint before update on sentinel "
					   "begin select raise(ignore); end");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  !committed && matches(&catalog, &quiet, 140),
		  "a zero-row checkpoint never publishes a marker");
	exec_sql(&catalog, "drop trigger reject_checkpoint");

	exec_sql(&catalog, "pragma foreign_keys = on;"
					   "create table parent(id integer primary key);"
					   "create table child(id references parent(id) deferrable initially deferred);"
					   "create trigger fail_commit after update on pipeline_state "
					   "when new.process_name = 'apply' begin insert into child values(1); end");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  !committed && matches(&catalog, &quiet, 140),
		  "a failed commit rolls back the checkpoint and marker");
	exec_sql(&catalog, "drop trigger fail_commit");

	asked_to_stop = 1;
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  !committed && matches(&catalog, &quiet, 140),
		  "a stop before commit rolls back the checkpoint and marker");
	unset_signal_flags();

	set_signal_handlers(false);
	sigset_t stop, previousMask, currentMask;
	sigemptyset(&stop);
	sigaddset(&stop, SIGTERM);
	check(sigprocmask(SIG_BLOCK, &stop, &previousMask) == 0 && raise(SIGTERM) == 0,
		  "make SIGTERM pending before the completion decision");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  !committed && matches(&catalog, &quiet, 140) &&
		  sigprocmask(SIG_SETMASK, NULL, &currentMask) == 0 &&
		  sigismember(&currentMask, SIGTERM) == 1 && get_current_signal(0) == 0,
		  "a pending stop prevents completion and preserves the caller signal mask");
	check(sigprocmask(SIG_SETMASK, &previousMask, NULL) == 0 &&
		  get_current_signal(0) == SIGTERM, "unmask the pending stop");
	unset_signal_flags();

	bool deferredStop = false;
	check(sqlite3_trace_v2(catalog.db, SQLITE_TRACE_STMT, stop_at_commit,
						   &deferredStop) == SQLITE_OK,
		  "install the commit signal trace");
	check(sentinel_finish_checkpoint(&catalog, 2, &crossing, 130, &committed) &&
		  committed &&
		  matches(&catalog, &crossing, 130),
		  "crossing finish releases the actual checkpoint and records exact endpos");
	check(sqlite3_trace_v2(catalog.db, 0, NULL, NULL) == SQLITE_OK && deferredStop &&
		  get_current_signal(0) == SIGTERM,
		  "a stop during commit is handled after completion");
	unset_signal_flags();

	check(sentinel_update_endpos(&catalog, 160) &&
		  sentinel_finish_checkpoint(&catalog, 2, &crossing, 160, &committed) &&
		  committed &&
		  matches(&catalog, &crossing, 160), "finish when saved W equals endpos");

	exec_sql(&catalog, "update sentinel set endpos = 'broken'");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 160, &committed) &&
		  !committed && stream_apply_marker_at_endpos(&catalog, 160),
		  "malformed endpos cannot be treated as an ordinary change");
	check(sentinel_update_endpos(&catalog, 170),
		  "set a new endpos for the integrity check");
	exec_sql(&catalog, "update sentinel set required_origins = null");
	check(!sentinel_finish_checkpoint(&catalog, 2, &crossing, 170, &committed) &&
		  !committed && stream_apply_marker_at_endpos(&catalog, 160),
		  "missing origin floors refuse completion before changing the marker");

	check(catalog_close(&catalog), "close terminal fixture catalog");
	(void) semaphore_finish(&catalog.sema);
	check(rmtree(dirname, true), "remove terminal fixture");
	puts("PASS: terminal");
	return 0;
}
