/*
 * src/bin/pgcopydb/ld_apply.c
 *     Implementation of a CLI to copy a database between two Postgres instances
 */

#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <sys/select.h>
#include <sys/wait.h>
#include <unistd.h>

#include "postgres.h"
#include "postgres_fe.h"
#include "pqexpbuffer.h"
#include "access/xlog_internal.h"
#include "access/xlogdefs.h"

#include "parson.h"

#include "catalog.h"
#include "cli_common.h"
#include "cli_root.h"
#include "copydb.h"
#include "env_utils.h"
#include "ld_dispatch.h"
#include "ld_spool.h"
#include "ld_store.h"
#include "ld_stream.h"
#include "ld_timing.h"
#include "ld_worker.h"
#include "lock_utils.h"
#include "log.h"
#include "parsing_utils.h"
#include "pidfile.h"
#include "pg_utils.h"
#include "schema.h"
#include "signals.h"
#include "string_utils.h"
#include "summary.h"

GUC applySettingsSync[] = {
	COMMON_GUC_SETTINGS,
	{ "synchronous_commit", "on" },
	{ "session_replication_role", "'replica'" },
	{ "row_security", "off" },
	{ NULL, NULL },
};

GUC applySettings[] = {
	COMMON_GUC_SETTINGS,
	{ "synchronous_commit", "off" },
	{ "session_replication_role", "'replica'" },
	{ "row_security", "off" },
	{ NULL, NULL },
};

/*
 * A group can stay open on the target across transform passes. No pipeline
 * sync happens inside it, so idle_in_transaction_session_timeout never arms.
 */
static GUC applySessionSettings17[] = {
	{ "transaction_timeout", "0" },
	{ NULL, NULL },
};

/*
 * A spool worker sets every setting before its first BEGIN, so that a group
 * never carries a SET. read committed is the isolation of a group of 9d8b660,
 * which takes it from the target default; stating it keeps the apply correct
 * on a target that defaults to repeatable read.
 */
static GUC applySpoolSettings[] = {
	COMMON_GUC_SETTINGS,
	{ "synchronous_commit", "on" },
	{ "session_replication_role", "'replica'" },
	{ "row_security", "off" },
	{ "default_transaction_isolation", "'read committed'" },
	{ "lock_timeout", "0" },
	{ "idle_in_transaction_session_timeout", "0" },
	{ NULL, NULL },
};

static GUC applySessionSettings14[] = {
	{ "idle_session_timeout", "0" },
	{ NULL, NULL },
};

static bool readTxnCommitLSN(LogicalMessageMetadata *metadata, const char *dir,
							 bool *txnCommitLSNFound);
static bool parseTxnMetadataFile(const char *filename, LogicalMessageMetadata *metadata);

static bool computeTxnMetadataFilename(uint32_t xid, const char *dir, char *filename);

static bool writeTxnCommitMetadata(LogicalMessageMetadata *mesg, const char *dir);

static bool setupConnection(PGSQL *pgsql, StreamApplyContext *context);
static bool stream_apply_store_lsn(StreamApplyContext *context, uint64_t lsn,
								   CopyDBSentinel *sentinel);
static bool stream_apply_spool_session(StreamApplyContext *context);
static bool stream_apply_spool_connect(StreamApplyContext *context);
static bool stream_apply_spool_group_open(StreamApplyContext *context);
static bool stream_apply_spool_ping(StreamApplyContext *context);
static bool stream_apply_spool_stmt(void *context, ReplayDBStmt *s);
static bool stream_apply_load_target_relkinds(StreamApplyContext *context);

static bool stream_apply_dml(StreamApplyContext *context, ReplayDBStmt *s);
static bool stream_apply_truncate(StreamApplyContext *context, const char *sql);
static bool stream_apply_prepare(StreamApplyContext *context, const char *name,
								 const char *sql);
static bool stream_apply_group_open(StreamApplyContext *context, GUC *settings);
static bool stream_apply_group_rollback(StreamApplyContext *context);
static bool stream_apply_group_commit(StreamApplyContext *context);
static bool stream_apply_group_close(StreamApplyContext *context,
									 PipelineStateEntry *current);
static bool stream_apply_finish_wal_worker(StreamSpecs *specs,
										   StreamApplyContext *context,
										   bool *finished);
static bool stream_apply_commit(StreamApplyContext *context, uint64_t lsn,
								char *timestamp);
static bool stream_apply_txn_body(StreamApplyContext *context,
								  uint32_t xid,
								  uint64_t begin_id,
								  uint64_t commitLSN,
								  bool *degrade);

/*
 * ApplyTxnState holds what the statements of one source transaction build up
 * in the open group. The SQLite path pulls them from its iterator and the raw
 * path is handed them by the statement source, and both run the same rules.
 */
typedef struct ApplyTxnState
{
	StreamApplyContext *context;
	uint32_t xid;
	uint64_t commitLSN;
	int rows;
	bool done;                  /* the COMMIT, ROLLBACK or degrade row came */
	bool rolledBack;
	bool degrade;
	bool hasTruncate;
	char commitTimestamp[PG_MAX_TIMESTAMP];
	TargetRelkind *sentRefresh;
} ApplyTxnState;

static void stream_apply_txn_init(ApplyTxnState *state,
								  StreamApplyContext *context,
								  uint32_t xid,
								  uint64_t commitLSN);
static bool stream_apply_txn_stmt(ApplyTxnState *state, ReplayDBStmt *s);
static bool stream_apply_txn_end(ApplyTxnState *state, bool success);

bool stream_apply_replaydb(StreamSpecs *specs, StreamApplyContext *context);


/*
 * stream_apply_marker_at_endpos reads the done marker of the raw path: the
 * apply row of pipeline_state with state done and the endpos it served as its
 * end LSN. Every other exit records that row with done false.
 */
bool
stream_apply_marker_at_endpos(DatabaseCatalog *sourceDB, uint64_t endpos)
{
	PipelineStateEntry apply = { 0 };

	return endpos != InvalidXLogRecPtr &&
		   pipeline_state_get(sourceDB, "apply", &apply) &&
		   apply.process_name[0] != '\0' &&
		   streq(apply.run_state, "done") &&
		   apply.run_end_lsn == endpos;
}


/*
 * stream_endpos_done_before answers whether a previous run already drained to
 * endpos. On the raw path only the marker answers it: one worker keeps its
 * origin at its last commit, which the cut can leave below endpos.
 */
bool
stream_endpos_done_before(DatabaseCatalog *sourceDB, bool rawSpool,
						  uint64_t endpos, uint64_t replayLSN)
{
	if (endpos == InvalidXLogRecPtr)
	{
		return false;
	}

	return rawSpool
		   ? stream_apply_marker_at_endpos(sourceDB, endpos)
		   : endpos <= replayLSN;
}


/*
 * stream_apply_catchup applies CDC changes stored in the SQLite replayDB to
 * the target database, catching up from the last-known replay LSN position.
 *
 * It replaces the old file-based approach (read .sql files written by
 * pgcopydb stream prefetch/transform) with a direct read from the replay
 * and stmt tables of the replayDB SQLite file.
 */
bool
stream_apply_catchup(StreamSpecs *specs)
{
	StreamApplyContext context = { 0 };

	if (!stream_apply_setup(specs, &context))
	{
		log_error("Failed to setup for catchup, see above for details");
		return false;
	}

	if (!context.apply)
	{
		log_notice("Apply mode is still disabled, quitting now");
		(void) stream_apply_cleanup(&context);
		return true;
	}

	/*
	 * In catchup-only mode (no live pipe from receive), read the receive
	 * process's pipeline_state to learn where it stopped.  Use that LSN as
	 * our endpos if the caller didn't supply one — this is how apply knows
	 * when to stop without an ENDPOS marker in the replay table.
	 */
	if (specs->pipe_rt[0] < 0 && context.endpos == InvalidXLogRecPtr)
	{
		PipelineStateEntry rs = { 0 };

		if (pipeline_state_get(specs->sourceDB, "receive", &rs) &&
			rs.process_name[0] != '\0' &&
			strcmp(rs.run_state, "done") == 0 &&
			rs.run_end_lsn != InvalidXLogRecPtr)
		{
			context.endpos = rs.run_end_lsn;
			log_info("Apply catchup: using receive run_end_lsn %X/%X as endpos",
					 LSN_FORMAT_ARGS(context.endpos));
		}
	}

	/*
	 * Initialise the transform context once (opens target connection for
	 * identifier quoting and prepares the generated-columns cache).
	 * Then do an initial pass to populate replayDB from whatever outputDB
	 * already contains (in CATCHUP mode this covers everything; in FOLLOW
	 * mode the main loop will call stream_transform_from_outputdb() again
	 * as more rows arrive in outputDB).
	 */
	if (context.rawSpool)
	{
		/* the statement builders read the two sets, and no target connection */
		if (!stream_transform_caches_init(specs))
		{
			log_error("Failed to prepare the caches of the statement builders");
			return false;
		}
	}
	else if (!stream_transform_context_init(specs))
	{
		log_error("Failed to initialize inline transform context");
		return false;
	}

	/*
	 * The single apply driver loop (stream_apply_replaydb) performs the inline
	 * transform stage itself, one dispatch per iteration, so there is no
	 * separate pre-loop transform pass: the first iteration primes replayDB
	 * from whatever outputDB already contains, and a mid-transaction endpos is
	 * handled inside the loop like any other terminal condition.
	 */
	(void) pipeline_state_start(specs->sourceDB, "apply", context.previousLSN);

	bool success = context.rawSpool
				   ? stream_apply_spool(specs, &context)
				   : stream_apply_replaydb(specs, &context);
	bool done = success;

	/* a WAL worker records done only once it finished at endpos */
	if (success && specs->walWorker)
	{
		success = stream_apply_finish_wal_worker(specs, &context, &done);
		done = success && done;
	}

	/*
	 * With endpos set, the raw path records done only when the driver reached
	 * the finish of the cut, so that exit code 0 and a resume both read the
	 * marker and never a run that a signal stopped short of endpos.
	 */
	bool marker = context.rawSpool && context.endpos != InvalidXLogRecPtr;

	if (marker)
	{
		done = success && context.reachedEndPos;
	}

	/* a run done at endpos may keep its origin below it */
	uint64_t endLSN = done && (marker || specs->walWorker)
					  ? context.stopEndpos : context.previousLSN;

	(void) pipeline_state_end(specs->sourceDB, "apply", endLSN, done);
	(void) stream_apply_cleanup(&context);

	return success;
}


/* stream_apply_stopping is true once a signal asked the apply to stop */
static bool
stream_apply_stopping(void)
{
	return asked_to_stop || asked_to_stop_fast || asked_to_quit;
}


/* how many 100 ms passes a WAL worker waits for its slot to be released */
#define APPLY_SLOT_RELEASE_WAIT 300


/*
 * stream_apply_advance_wal_worker_slot waits until the walsender of receive
 * let go of the slot of this WAL worker, then advances the slot to lsn.
 */
static bool
stream_apply_advance_wal_worker_slot(StreamSpecs *specs, uint64_t lsn,
									 bool *advanced)
{
	PGSQL src = { 0 };
	uint64_t slotLSN = InvalidXLogRecPtr;
	char *slotName = specs->slot.slotName;

	*advanced = false;

	if (!pgsql_init(&src, specs->connStrings->source_pguri, PGSQL_CONN_SOURCE))
	{
		/* errors have already been logged */
		return false;
	}

	/* the walsender exits once it reads the end of the closed connection */
	bool success = true;

	for (int i = 0; success && slotLSN == InvalidXLogRecPtr; i++)
	{
		if (stream_apply_stopping())
		{
			(void) pgsql_finish(&src);
			return true;
		}

		success = pgsql_replication_slot_inactive_lsn(&src, slotName, &slotLSN);

		if (success && slotLSN == InvalidXLogRecPtr)
		{
			if (i == APPLY_SLOT_RELEASE_WAIT)
			{
				log_error("Failed to advance replication slot \"%s\" to "
						  "%X/%X: a walsender still uses it after %d s",
						  slotName,
						  LSN_FORMAT_ARGS(lsn),
						  APPLY_SLOT_RELEASE_WAIT / 10);
				success = false;
				break;
			}

			pg_usleep(100 * 1000);
		}
	}

	if (success && slotLSN < lsn)
	{
		success = pgsql_replication_slot_advance(&src, slotName, lsn, &slotLSN);
	}

	(void) pgsql_finish(&src);

	if (!success)
	{
		/* errors have already been logged */
		return false;
	}

	if (slotLSN < lsn)
	{
		log_error("Failed to advance replication slot \"%s\" to %X/%X: "
				  "it is at %X/%X",
				  slotName,
				  LSN_FORMAT_ARGS(lsn),
				  LSN_FORMAT_ARGS(slotLSN));
		return false;
	}

	if (slotLSN > lsn)
	{
		log_warn("Replication slot \"%s\" is at %X/%X, past %X/%X",
				 slotName,
				 LSN_FORMAT_ARGS(slotLSN),
				 LSN_FORMAT_ARGS(lsn));
	}

	*advanced = true;

	return true;
}


/*
 * stream_apply_wait_upstream_done waits for the done signal of receive, or a
 * stop signal. Receive signals before it records 'done', or not at all, and
 * the follow process keeps the write end open: EOF never ends this wait.
 */
static bool
stream_apply_wait_upstream_done(StreamSpecs *specs)
{
	int pipe_rd = specs->pipe_rt[0];

	while (!specs->upstream_done && pipe_rd > 0 && !stream_apply_stopping())
	{
		PipelineStateEntry receive = { 0 };

		bool running =
			!pipeline_state_get(specs->sourceDB, "receive", &receive) ||
			streq(receive.run_state, "running");

		fd_set rfds;
		FD_ZERO(&rfds);
		FD_SET(pipe_rd, &rfds);
		struct timeval tv = { .tv_sec = 0, .tv_usec = running ? 100 * 1000 : 0 };

		int nready = select(pipe_rd + 1, &rfds, NULL, NULL, &tv);

		if (nready < 0 && errno != EINTR)
		{
			log_error("apply select() on pipe: %m");
			return false;
		}

		if (nready > 0 && FD_ISSET(pipe_rd, &rfds))
		{
			(void) stream_recv_upstream_done(specs, pipe_rd);
		}
		else if (!running)
		{
			break;
		}
	}

	return true;
}


/*
 * stream_apply_finish_wal_worker moves the slot and origin of a WAL worker to
 * the endpos its loop stopped at, or to where a COMMIT record spanning it
 * starts, only when this run drained there. Then it sets finished.
 */
static bool
stream_apply_finish_wal_worker(StreamSpecs *specs,
							   StreamApplyContext *context,
							   bool *finished)
{
	uint64_t endpos = context->stopEndpos;

	*finished = false;

	if (stream_apply_stopping() ||
		!context->reachedEndPos ||
		endpos == InvalidXLogRecPtr)
	{
		return true;
	}

	if (endpos < context->previousLSN)
	{
		log_warn("Apply committed up to %X/%X, past endpos %X/%X: "
				 "not moving origin \"%s\" to endpos",
				 LSN_FORMAT_ARGS(context->previousLSN),
				 LSN_FORMAT_ARGS(endpos),
				 context->origin);
		return true;
	}

	if (!stream_apply_wait_upstream_done(specs))
	{
		/* errors have already been logged */
		return false;
	}

	if (stream_apply_stopping())
	{
		return true;
	}

	/* receive signals no LSN after a signal */
	if (!specs->upstream_done ||
		specs->upstream_done_lsn < endpos ||
		specs->upstream_confirm_lsn == InvalidXLogRecPtr)
	{
		log_warn("Receive stopped at %X/%X, before endpos %X/%X: "
				 "not moving origin \"%s\" to endpos",
				 LSN_FORMAT_ARGS(specs->upstream_done_lsn),
				 LSN_FORMAT_ARGS(endpos),
				 context->origin);
		return true;
	}

	ReplayDBOutputMessage pending = { 0 };

	if (!ld_store_lookup_output_complete_txn(specs->outputDB,
											 context->previousLSN,
											 endpos,
											 &pending))
	{
		log_error("Failed to look up the transactions left to apply "
				  "in outputDB, see above for details");
		return false;
	}

	if (pending.lsn != InvalidXLogRecPtr)
	{
		log_error("Apply stopped at %X/%X while outputDB still holds xid %u "
				  "committing at %X/%X, at or below endpos %X/%X",
				  LSN_FORMAT_ARGS(context->previousLSN),
				  pending.xid,
				  LSN_FORMAT_ARGS(pending.lsn),
				  LSN_FORMAT_ARGS(endpos));
		return false;
	}

	/* replay_lsn, from the origin, is what receive confirms to the slot */
	uint64_t confirmLSN = Min(endpos, specs->upstream_confirm_lsn);
	bool advanced = false;

	/* before the origin: a stop in between leaves a resume to move both */
	if (!stream_apply_advance_wal_worker_slot(specs, confirmLSN, &advanced))
	{
		/* errors have already been logged */
		return false;
	}

	if (!advanced || stream_apply_stopping())
	{
		return true;
	}

	/* an empty transaction moves the origin only once it has an xid */
	if (context->previousLSN < confirmLSN)
	{
		PGSQL *applyPgConn = &(context->applyPgConn);
		char timestamp[PG_MAX_TIMESTAMP] = { 0 };

		/* that commit drains the pipeline: an error shows before 'done' */
		if (!pgsql_timestamptz_to_string(feGetCurrentTimestamp(),
										 timestamp, sizeof(timestamp)) ||
			!pgsql_begin(applyPgConn) ||
			!pgsql_execute(applyPgConn, "SELECT txid_current()") ||
			!stream_apply_commit(context, confirmLSN, timestamp))
		{
			log_error("Failed to move replication origin \"%s\" to %X/%X",
					  context->origin, LSN_FORMAT_ARGS(confirmLSN));
			return false;
		}

		context->previousLSN = confirmLSN;
	}

	CopyDBSentinel sentinel = { 0 };

	if (!sentinel_sync_apply(context->sourceDB, confirmLSN, false, &sentinel))
	{
		log_error("Failed to record replay_lsn %X/%X at endpos %X/%X",
				  LSN_FORMAT_ARGS(confirmLSN),
				  LSN_FORMAT_ARGS(endpos));
		return false;
	}

	log_info("Moved replication slot \"%s\" and origin \"%s\" to %X/%X "
			 "at endpos %X/%X",
			 specs->slot.slotName,
			 context->origin,
			 LSN_FORMAT_ARGS(confirmLSN),
			 LSN_FORMAT_ARGS(endpos));

	*finished = true;

	return true;
}


/* how often (in driver iterations) to checkpoint the in-memory apply state */
#define APPLY_STATE_SYNC_EVERY 64

/*
 * How many consecutive passes may move nothing at all while the spool still
 * holds committed work below endpos.  Those passes sleep 100 ms, so this is
 * thirty seconds: three times STREAM_EMPTY_TX_TIMEOUT, so a receive that is
 * merely idle still resets the count with its keepalives well before the
 * bound, and only a pipeline that has actually stopped reaches it.
 */
#define APPLY_DRAIN_STALL_LIMIT 300

/*
 * stream_apply_state_progressed returns true when the in-memory apply pipeline
 * state advanced between two snapshots — i.e. the transform stage wrote a new
 * transaction to replayDB, or the apply stage committed one to the target.
 * The driver uses this to avoid declaring "done" in the same iteration in
 * which work was actually produced.
 */
static bool
stream_apply_state_progressed(const PipelineStateEntry *before,
							  const PipelineStateEntry *after)
{
	return before->last_xid != after->last_xid ||
		   before->last_txn_begin_lsn != after->last_txn_begin_lsn ||
		   before->last_txn_end_lsn != after->last_txn_end_lsn ||
		   before->last_txn_complete != after->last_txn_complete ||
		   before->last_txn_processed != after->last_txn_processed ||
		   before->run_end_lsn != after->run_end_lsn;
}


/* apply_group_limit reads a positive group limit from the environment */
static int
apply_group_limit(const char *name, int fallback)
{
	char value[BUFSIZE] = { 0 };
	int limit = 0;

	if (!env_exists(name))
	{
		return fallback;
	}

	if (get_env_copy(name, value, sizeof(value)) &&
		stringToInt(value, &limit) &&
		limit > 0)
	{
		return limit;
	}

	log_warn("Ignoring %s=\"%s\", which is not a positive integer, using %d",
			 name, value, fallback);

	return fallback;
}


ApplyGroupLimits
apply_group_limits(void)
{
	ApplyGroupLimits limits;
	limits.txns = apply_group_limit("PGCOPYDB_APPLY_GROUP_TXNS", 100);
	limits.rows = apply_group_limit("PGCOPYDB_APPLY_GROUP_ROWS", 10000);
	limits.ms = apply_group_limit("PGCOPYDB_APPLY_GROUP_MS", 200);
	return limits;
}


/* the idle wait of a pass that found no transaction to send, in ms */
#define APPLY_SPOOL_IDLE_MS 10

/* how long the worker may send nothing before it holds the pipeline open */
#define APPLY_SPOOL_IDLE_PING_MS 10000

/* how often a worker with nothing to send reads the catalog */
#define APPLY_SPOOL_POLL_MS 100


/* A pipeline sync expects a result from a real query. */
static bool
stream_apply_spool_ping(StreamApplyContext *context)
{
	PGSQL *pg = &context->applyPgConn;
	return pgsql_execute(pg, "select 1") && pgsql_sync_pipeline(pg);
}


WorkerAction
worker_next_action(const WorkerDecision *state)
{
	if (state->stopping)
	{
		return WORKER_STOP;
	}
	if (state->groupOpen &&
		(state->holdGeneration != 0 || state->finishLSN != 0 ||
		 state->want > state->origin))
	{
		return WORKER_FORCE_COMMIT;
	}
	if (state->groupOpen && state->groupLimit)
	{
		return WORKER_COMMIT;
	}
	if (state->holdGeneration != 0 &&
		state->holdGeneration != state->acknowledgedHold)
	{
		return WORKER_ACK_HOLD;
	}
	if (state->finishLSN != 0)
	{
		return WORKER_FINISH;
	}
	if (!state->go || state->holdGeneration != 0)
	{
		return WORKER_IDLE;
	}
	if (state->hasRecord &&
		(state->assignedElsewhere || state->endLSN <= state->origin))
	{
		return WORKER_SKIP;
	}
	if (state->groupOpen && state->barrier && !state->groupBarrier)
	{
		return WORKER_COMMIT;
	}
	if (!state->hasRecord || (state->cut != 0 && state->endLSN > state->cut))
	{
		return state->groupOpen ? WORKER_COMMIT : WORKER_IDLE;
	}
	if (state->waiting)
	{
		return state->groupOpen ? WORKER_COMMIT : WORKER_WAIT;
	}
	return WORKER_SEND;
}


/*
 * stream_apply_spool_open_reader opens the reader of the raw spool at the
 * position the target committed.
 *
 * A receive start unlinks a last segment that holds no transaction and creates
 * it again, so a worker that kept its reader open would read the unlinked
 * inode for good. The worker therefore opens the reader again after every
 * receive start, and after a group that rolled back, whose members it reads
 * again.
 */
bool
stream_apply_spool_open_reader(StreamApplyContext *context, SpoolReader *reader,
							   bool *opened)
{
	if (*opened)
	{
		(void) spool_reader_close(reader);
		*opened = false;
	}

	if (!spool_reader_open(reader, context->paths.dir, context->previousLSN))
	{
		/* errors have already been logged */
		(void) spool_reader_close(reader);
		return false;
	}

	*opened = true;

	return true;
}


/* opens a group of the raw path: no SET, and an xid for the origin to ride on */
static bool
stream_apply_spool_group_open(StreamApplyContext *context)
{
	if (!stream_apply_group_open(context, NULL))
	{
		/* errors have already been logged */
		return false;
	}

	/* a target transaction without an xid writes no commit record */
	if (!pgsql_execute(&(context->applyPgConn), "SELECT txid_current()"))
	{
		/* errors have already been logged */
		(void) stream_apply_group_rollback(context);
		return false;
	}

	return true;
}


/*
 * stream_apply_spool_stmt takes one statement from the statement source. A
 * degrade stops the source, which only a false return does, and the driver
 * reads the member again in a group of its own.
 */
static bool
stream_apply_spool_stmt(void *context, ReplayDBStmt *s)
{
	ApplyTxnState *state = (ApplyTxnState *) context;

	return stream_apply_txn_stmt(state, s) && !state->degrade;
}


/* the cut of the endpos in force, and the endpos that fixed it */
typedef struct ApplySpoolCut
{
	uint64_t endpos;
	uint64_t lsn;
} ApplySpoolCut;


/*
 * stream_apply_spool_cut fixes the cut of an endpos that arrived or changed.
 * It commits the open group first, so that the cut is the larger of endpos and
 * the commits the worker has already made.
 */
static bool
stream_apply_spool_cut(StreamApplyContext *context, PipelineStateEntry *current,
					   ApplySpoolCut *cut)
{
	uint64_t endpos = context->endpos;

	if (endpos == cut->endpos)
	{
		return true;
	}

	if (context->groupOpen && !stream_apply_group_close(context, current))
	{
		/* errors have already been logged */
		return false;
	}

	cut->endpos = endpos;
	cut->lsn = Max(endpos, context->previousLSN);

	if (endpos != InvalidXLogRecPtr)
	{
		log_info("Apply cuts at %X/%X for endpos %X/%X, with the target "
				 "committed up to %X/%X",
				 LSN_FORMAT_ARGS(cut->lsn),
				 LSN_FORMAT_ARGS(endpos),
				 LSN_FORMAT_ARGS(context->previousLSN));
	}

	return true;
}


/*
 * stream_apply_spool_receive_done is true once receive finished at or past
 * endpos: the lifecycle signal carries the LSN it stopped at, and a run with
 * no pipe left to read reads the row that receive recorded.
 */
static bool
stream_apply_spool_receive_done(StreamSpecs *specs, uint64_t endpos)
{
	if (specs->upstream_done)
	{
		/* a pipe closed without an LSN reports zero, which is below endpos */
		return endpos <= specs->upstream_done_lsn;
	}

	if (specs->pipe_rt[0] > 0)
	{
		return false;
	}

	PipelineStateEntry receive = { 0 };

	return pipeline_state_get(specs->sourceDB, "receive", &receive) &&
		   receive.process_name[0] != '\0' &&
		   streq(receive.run_state, "done") &&
		   endpos <= receive.run_end_lsn;
}


/*
 * stream_apply_spool_finish ends the run at the cut. It needs all of: endpos
 * set, receive done at or past it, nothing at or below the cut left to apply
 * (the caller read a record above the cut, or found none), no open group, and
 * no stop signal. Only this exit writes the done marker.
 */
static bool
stream_apply_spool_finish(StreamSpecs *specs, StreamApplyContext *context,
						  const ApplySpoolCut *cut)
{
	if (cut->endpos == InvalidXLogRecPtr ||
		context->groupOpen ||
		stream_apply_stopping() ||
		!stream_apply_spool_receive_done(specs, cut->endpos))
	{
		return false;
	}

	context->reachedEndPos = true;
	context->stopEndpos = cut->endpos;

	/* the cut can lie above the last commit, and replay_lsn measures work */
	(void) stream_apply_sync_sentinel(context, false);

	log_notice("Apply reached the cut %X/%X of endpos %X/%X, "
			   "with the target committed up to %X/%X",
			   LSN_FORMAT_ARGS(cut->lsn),
			   LSN_FORMAT_ARGS(cut->endpos),
			   LSN_FORMAT_ARGS(context->previousLSN));

	return true;
}


/*
 * stream_apply_spool applies the indexed transactions of the raw spool to the
 * target, in commit groups, with no SQLite file and no transform pass in the
 * path. The worker reads the index in commit order and skips every record at
 * or below its origin, so what it has applied is exactly what its origin says.
 *
 * With endpos set the driver applies a transaction if and only if its commit
 * is at or below the cut, and it ends the run at the finish of that cut. Every
 * other exit, a signal included, leaves the done marker unwritten.
 */
bool
stream_apply_spool(StreamSpecs *specs, StreamApplyContext *context)
{
	SpoolReader reader = { 0 };
	bool opened = false;
	bool success = true;

	/* the receive run that the reader was opened after */
	PipelineStateEntry receive = { 0 };

	(void) pipeline_state_get(specs->sourceDB, "receive", &receive);

	/* pipe_rt[0] carries the out-of-band "receive done" lifecycle signal */
	int pipe_rd = (specs->pipe_rt[0] > 0) ? specs->pipe_rt[0] : -1;

	PipelineStateEntry current = { 0 };
	strlcpy(current.process_name, "apply", sizeof(current.process_name));
	current.run_start_lsn = context->previousLSN;
	current.last_txn_end_lsn = context->previousLSN;
	current.run_end_lsn = context->previousLSN;

	specs->private.applyState = &current;

	/* PGCOPYDB_APPLY_GROUP_TXNS=1 applies one source transaction per COMMIT */
	ApplyGroupLimits group = apply_group_limits();

	log_info("Applying CDC changes from the raw spool \"%s\" after LSN %X/%X, "
			 "up to %d transactions, %d rows or %d ms per target transaction",
			 context->paths.dir,
			 LSN_FORMAT_ARGS(context->previousLSN),
			 group.txns, group.rows, group.ms);

	context->groupOpen = false;
	context->groupCursorLSN = context->previousLSN;

	/* when the worker last sent a statement, which bounds its idle time */
	int64_t sent = feGetCurrentTimestamp();

	/* when it last read the catalog, which its idle wait is shorter than */
	int64_t polled = 0;

	/* block on the pipe only after a pass that found nothing to do */
	bool idle = false;

	/* the cut of the endpos in force */
	ApplySpoolCut cut = { 0 };

	/* the commit of the record left above the cut, which a raise applies */
	uint64_t atCut = InvalidXLogRecPtr;

	for (;;)
	{
		if (stream_apply_stopping())
		{
			/* the signal interrupts any query, a group COMMIT included */
			if (context->groupOpen)
			{
				log_info("Apply leaves %d transactions after %X/%X "
						 "uncommitted, the next run applies them again",
						 context->groupTxns,
						 LSN_FORMAT_ARGS(context->previousLSN));
				context->groupOpen = false;
				context->groupCursorLSN = context->previousLSN;
			}

			log_info("Apply process received a shutdown signal, stopping");
			break;
		}

		/* the lifecycle pipe, which also serves as the idle wait */
		if (!specs->upstream_done && pipe_rd >= 0)
		{
			fd_set rfds;
			FD_ZERO(&rfds);
			FD_SET(pipe_rd, &rfds);
			struct timeval tv = {
				.tv_sec = 0,
				.tv_usec = idle ? APPLY_SPOOL_IDLE_MS * 1000 : 0
			};

			int nready = select(pipe_rd + 1, &rfds, NULL, NULL, &tv);

			if (nready < 0 && errno != EINTR)
			{
				log_error("apply select() on pipe: %m");
				success = false;
				break;
			}

			if (nready > 0 && FD_ISSET(pipe_rd, &rfds))
			{
				(void) stream_recv_upstream_done(specs, pipe_rd);
				pipe_rd = -1;
			}
		}
		else if (idle)
		{
			pg_usleep(APPLY_SPOOL_IDLE_MS * 1000);
		}

		idle = false;

		/*
		 * At the cut: the worker sends nothing more until a raised endpos
		 * moves the cut above the record it left, or the finish ends the run.
		 */
		if (atCut != InvalidXLogRecPtr)
		{
			if (feGetCurrentTimestamp() - polled >= APPLY_SPOOL_POLL_MS * 1000LL)
			{
				polled = feGetCurrentTimestamp();

				if (!stream_apply_sync_sentinel(context, false))
				{
					log_warn("Failed to sync sentinel while waiting "
							 "at the cut %X/%X",
							 LSN_FORMAT_ARGS(cut.lsn));
				}

				if (!stream_apply_spool_cut(context, &current, &cut))
				{
					/* errors have already been logged */
					success = false;
					break;
				}
			}

			if (cut.lsn < atCut)
			{
				if (stream_apply_spool_finish(specs, context, &cut))
				{
					break;
				}

				idle = true;
				continue;
			}

			/* the raised cut covers that record: read it again */
			if (!stream_apply_spool_open_reader(context, &reader, &opened))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			atCut = InvalidXLogRecPtr;
		}

		if (!opened &&
			!stream_apply_spool_open_reader(context, &reader, &opened))
		{
			success = false;
			break;
		}

		bool found = false;

		if (!spool_reader_next(&reader, &found))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		if (!found)
		{
			if (context->groupOpen &&
				!stream_apply_group_close(context, &current))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			if (feGetCurrentTimestamp() - polled >= APPLY_SPOOL_POLL_MS * 1000LL)
			{
				polled = feGetCurrentTimestamp();

				if (!stream_apply_sync_sentinel(context, false))
				{
					log_warn("Failed to sync sentinel when caught up "
							 "with the spool");
				}

				current.run_end_lsn = context->previousLSN;

				/* a receive start may have replaced the segment it waits in */
				PipelineStateEntry started = { 0 };

				if (pipeline_state_get(specs->sourceDB, "receive", &started) &&
					(started.pid != receive.pid ||
					 started.started_at != receive.started_at))
				{
					receive = started;

					if (!stream_apply_spool_open_reader(context, &reader,
														&opened))
					{
						success = false;
						break;
					}
				}
			}

			if (!stream_apply_spool_cut(context, &current, &cut))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			/* the spool holds nothing left, at or below the cut or above it */
			if (stream_apply_spool_finish(specs, context, &cut))
			{
				break;
			}

			/*
			 * An idle source leaves the pipeline untouched, where the server
			 * and the network cannot report a broken connection. An empty
			 * query string returns PGRES_EMPTY_QUERY, which is not a result
			 * the pipeline sync accepts, so the statement is select 1.
			 */
			if (feGetCurrentTimestamp() - sent >= APPLY_SPOOL_IDLE_PING_MS * 1000LL)
			{
				if (!stream_apply_spool_ping(context))
				{
					log_error("Failed to hold the apply pipeline open "
							  "while the source is idle");
					success = false;
					break;
				}

				sent = feGetCurrentTimestamp();
			}

			idle = true;
			continue;
		}

		SpoolIndexRecord *record = &(reader.record);

		/*
		 * The transactions this worker has applied are exactly those at or
		 * below its origin, because it commits them in commit order and every
		 * group commit moves the origin to its last member.
		 */
		if (record->endLSN <= context->previousLSN)
		{
			log_debug("Skip already-applied txn %u committing at %X/%X, "
					  "at or below %X/%X",
					  record->xid,
					  LSN_FORMAT_ARGS(record->endLSN),
					  LSN_FORMAT_ARGS(context->previousLSN));
			continue;
		}

		/* an endpos set while the group is open keeps its later members out */
		if (context->groupOpen)
		{
			CopyDBSentinel sentinel = { 0 };

			/* as stream_apply_sync_sentinel: keep the last endpos */
			if (sentinel_get(context->sourceDB, &sentinel))
			{
				context->endpos = sentinel.endpos;
			}
			else
			{
				log_warn("Failed to read endpos from the sentinel, "
						 "keeping %X/%X",
						 LSN_FORMAT_ARGS(context->endpos));
			}
		}

		if (!stream_apply_spool_cut(context, &current, &cut))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		/* a transaction committing above the cut is not applied */
		if (cut.endpos != InvalidXLogRecPtr && cut.lsn < record->endLSN)
		{
			log_info("Apply leaves txn %u committing at %X/%X above the cut "
					 "%X/%X of endpos %X/%X",
					 record->xid,
					 LSN_FORMAT_ARGS(record->endLSN),
					 LSN_FORMAT_ARGS(cut.lsn),
					 LSN_FORMAT_ARGS(cut.endpos));

			if (context->groupOpen &&
				!stream_apply_group_close(context, &current))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			atCut = record->endLSN;
			continue;
		}

		/* a member that could not join the last group starts a new one */
		if (context->groupOpen &&
			record->endLSN == context->groupBreakLSN &&
			!stream_apply_group_close(context, &current))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		current.last_xid = record->xid;
		current.last_txn_begin_lsn = record->finalLSN;
		current.last_txn_end_lsn = InvalidXLogRecPtr;
		current.last_txn_complete = false;
		current.last_txn_processed = false;

		if (!context->groupOpen && !stream_apply_spool_group_open(context))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		ApplyTxnState state = { 0 };

		(void) stream_apply_txn_init(&state, context,
									 record->xid, record->endLSN);

		/*
		 * A record of no change frames, and one whose changes yield no
		 * statement, reach the group as an empty member: it is applied as an
		 * origin advance with no DML, merged like any other member.
		 */
		bool applied = stream_spool_statements(specs, &reader,
											   &stream_apply_spool_stmt,
											   &state);

		if (!stream_apply_txn_end(&state, applied || state.degrade))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		if (state.degrade)
		{
			/*
			 * Either the rows of this member are rolled back with the group
			 * before it, or that group commits now. Both leave the reader
			 * above a position it has to read again.
			 */
			context->groupBreakLSN = record->endLSN;

			if ((context->groupOpen &&
				 !stream_apply_group_close(context, &current)) ||
				!stream_apply_spool_open_reader(context, &reader, &opened))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			continue;
		}

		sent = feGetCurrentTimestamp();

		current.last_txn_end_lsn = record->endLSN;
		current.last_txn_complete = true;

		if (context->groupTxns < group.txns &&
			context->groupRows < group.rows &&
			feGetCurrentTimestamp() - context->groupStart < group.ms * 1000LL)
		{
			continue;
		}

		if (!stream_apply_group_close(context, &current))
		{
			/* errors have already been logged */
			success = false;
			break;
		}
	}

	if (opened)
	{
		(void) spool_reader_close(&reader);
	}

	/* publish the replay_lsn that the once-a-second limit still holds back */
	context->sentinelSyncTime = 0;
	(void) stream_apply_sync_sentinel(context, false);

	log_info("Applied %lld transactions in %lld target transactions",
			 (long long) context->groupedTxnsCommitted,
			 (long long) context->groupsCommitted);

	/* enforce a final durable checkpoint of the in-memory apply state */
	(void) pipeline_state_sync(specs->sourceDB, &current);
	specs->private.applyState = NULL;

	return success;
}


typedef struct ApplyWorker
{
	StreamSpecs *specs;
	StreamApplyContext *context;
	FollowWorkerProgress *progress;
	unsigned int index;
	pid_t parent;
	SpoolReader reader;
	DispatchLogReader assignments;
	SpoolAssignmentRecord assignment;
	uint64_t segment;
	uint64_t scannedLSN;
	bool opened;
	bool hasRecord;
	bool groupBarrier;
	bool finished;
	int64_t lastSent;
	double idleSeconds;
	double waitSeconds;
	uint64_t forcedCommits;
	CdcTiming timing;
	uint64_t largeStart;
	uint64_t largeEndLSN;
} ApplyWorker;


static bool
worker_commit(ApplyWorker *worker)
{
	if (!stream_apply_group_commit(worker->context))
	{
		return false;
	}
	if (worker->largeEndLSN != 0 && worker->context->previousLSN >= worker->largeEndLSN)
	{
		cdc_timing_span(&worker->timing, "large", worker->largeStart);
		worker->largeEndLSN = 0;
	}
	worker->lastSent = feGetCurrentTimestamp();
	return shared_publish(worker->progress, worker->context->previousLSN);
}


static void
worker_close_reader(ApplyWorker *worker)
{
	if (worker->opened)
	{
		spool_reader_close(&worker->reader);
		worker->opened = false;
	}
	dispatch_log_close(&worker->assignments);
	worker->segment = 0;
	worker->scannedLSN = 0;
	worker->hasRecord = false;
}


/* W chooses the segment. Check each index record before skipping its assignment. */
static bool
worker_open_reader(ApplyWorker *worker, uint64_t watermark)
{
	worker_close_reader(worker);
	worker->opened = true;
	bool opened = spool_reader_open(&worker->reader, worker->context->paths.dir,
									watermark);
	if (opened && (worker->reader.missingPrefix || worker->reader.indexFd < 0))
	{
		log_error("Published assignments are missing their index prefix at %X/%X",
				  LSN_FORMAT_ARGS(watermark));
		return false;
	}
	worker->reader.after = 0;
	return opened;
}


static bool
worker_read_record(ApplyWorker *worker, uint64_t published)
{
	SpoolReader *reader = &worker->reader;
	uint64_t expected = reader->nextSeq;
	bool found = false;

	if (!spool_reader_next(reader, &found))
	{
		return false;
	}
	if (!found || reader->record.seq != expected ||
		reader->record.endLSN <= worker->scannedLSN)
	{
		log_error("Published index is missing ordered transaction %" PRIu64,
				  expected);
		return false;
	}
	worker->scannedLSN = reader->record.endLSN;
	if (worker->scannedLSN <= shared_load(&worker->specs->shared->lowWaterMark))
	{
		worker->assignment = (SpoolAssignmentRecord) {
			.seq = expected, .endLSN = worker->scannedLSN, .worker = MAX_WAL_WORKERS
		};
		worker->hasRecord = true;
		return true;
	}
	if (worker->segment != reader->segment)
	{
		dispatch_log_close(&worker->assignments);
		if (!dispatch_log_open(&worker->assignments, reader->dirname, reader->segment))
		{
			return false;
		}
		worker->segment = reader->segment;
	}

	SpoolAssignmentRecord *assignment = &worker->assignment;
	do {
		if (!dispatch_log_next(&worker->assignments, published, assignment, &found))
		{
			return false;
		}
	} while (found && assignment->seq < expected);

	if (!found && worker->scannedLSN <= shared_load(&worker->specs->shared->lowWaterMark))
	{
		/* Cleanup may remove an assignment after the index record is read. */
		return true;
	}
	if (!found || assignment->seq != expected ||
		assignment->endLSN != worker->scannedLSN ||
		assignment->worker >= (unsigned int) worker->specs->walWorkers)
	{
		log_error("Invalid or missing published assignment for transaction %" PRIu64,
				  expected);
		return false;
	}
	for (unsigned int i = 0; i < assignment->waitCount; i++)
	{
		if (assignment->waits[i].worker >= (unsigned int) worker->specs->walWorkers)
		{
			log_error("Invalid worker in wait for transaction %" PRIu64, expected);
			return false;
		}
	}
	worker->hasRecord = true;
	return true;
}


static bool
worker_next_record(ApplyWorker *worker)
{
	FollowShared *shared = worker->specs->shared;

	for (int attempt = 0; attempt < 3; attempt++)
	{
		uint64_t watermark = shared_load(&shared->lowWaterMark);
		uint64_t published = shared_load(&shared->assignedSeq);

		if (published == 0)
		{
			return true;
		}
		if (!worker->opened && !worker_open_reader(worker, watermark))
		{
			if (worker->reader.missingFile ||
				(worker->reader.missingPrefix &&
				 shared_load(&shared->lowWaterMark) > watermark))
			{
				worker_close_reader(worker);
				continue;
			}
			return false;
		}
		if (worker->reader.nextSeq > published || worker_read_record(worker, published))
		{
			return true;
		}

		/* Cleanup may have dropped a segment after we began scanning it. */
		if (!worker->reader.missingFile ||
			(worker->context->groupOpen && !worker_commit(worker)))
		{
			return false;
		}
		worker_close_reader(worker);
	}
	return false;
}


/* Raise wants only after the group is closed, and keep checking stop and hold. */
static bool
worker_waits(ApplyWorker *worker, bool raise)
{
	bool waiting = false;
	for (unsigned int i = 0; i < worker->assignment.waitCount; i++)
	{
		const SpoolAssignmentWait *wait = &worker->assignment.waits[i];
		FollowWorkerProgress *other = &worker->specs->shared->workers[wait->worker];

		if (shared_load(&other->progress) < wait->endLSN)
		{
			waiting = true;
			if (raise)
			{
				shared_raise_want(other, wait->endLSN);
			}
		}
	}
	return waiting;
}


static bool
worker_send(ApplyWorker *worker, int groupRows)
{
	StreamApplyContext *context = worker->context;
	SpoolIndexRecord *record = &worker->reader.record;
	ApplyTxnState state;

	if (worker->timing.file != NULL && record->changes > (uint64_t) groupRows)
	{
		/* A TRUNCATE can roll back and replay the group before it commits. */
		if (worker->largeEndLSN == 0)
		{
			worker->largeStart = cdc_timing_now(&worker->timing);
		}
		worker->largeEndLSN = Max(worker->largeEndLSN, record->endLSN);
	}
	shared_store(&worker->progress->sendingSeq, record->seq);
	if (!context->groupOpen)
	{
		if (!stream_apply_spool_group_open(context))
		{
			return false;
		}
		worker->groupBarrier = worker->assignment.barrier;
	}

	stream_apply_txn_init(&state, context, record->xid, record->endLSN);
	bool applied = stream_spool_statements(worker->specs, &worker->reader,
										   &stream_apply_spool_stmt, &state);
	if (!stream_apply_txn_end(&state, applied || state.degrade) || state.rolledBack)
	{
		return false;
	}
	shared_store(&worker->progress->sendingSeq, 0);
	worker->lastSent = feGetCurrentTimestamp();
	worker->hasRecord = false;

	if (state.degrade)
	{
		context->groupBreakLSN = record->endLSN;
		bool settled = context->groupOpen ? worker_commit(worker) :
					   pgsql_sync_pipeline(&context->applyPgConn);

		/* An earlier member may have been rolled back with this TRUNCATE. */
		worker_close_reader(worker);
		return settled;
	}

	/* Release TRUNCATE's exclusive locks before starting the next member. */
	return !state.hasTruncate || worker_commit(worker);
}


static void
worker_pause(ApplyWorker *worker, bool waiting)
{
	uint64_t idleStart = worker->timing.file != NULL && !waiting
						 ? cdc_timing_now(&worker->timing) : 0;
	int64_t start = feGetCurrentTimestamp();
	pg_usleep(1000L);
	double elapsed = (feGetCurrentTimestamp() - start) / 1000000.0;
	if (waiting)
	{
		worker->waitSeconds += elapsed;
	}
	else
	{
		worker->idleSeconds += elapsed;
		if (worker->timing.file != NULL)
		{
			cdc_timing_span(&worker->timing, "idle", idleStart);
		}
	}
}


static bool
worker_can_finish(const ApplyWorker *worker)
{
	return getppid() == worker->parent && !stream_apply_stopping() &&
		   shared_load(&worker->specs->shared->stop) == 0;
}


static bool
worker_finish(ApplyWorker *worker, uint64_t finishLSN)
{
	StreamApplyContext *context = worker->context;
	PGSQL *applyPgConn = &context->applyPgConn;
	if (!worker_can_finish(worker) || !pgsql_disable_pipeline_mode(applyPgConn))
	{
		return false;
	}

	if (context->previousLSN < finishLSN)
	{
		char timestamp[PG_MAX_TIMESTAMP] = { 0 };

		/* An empty transaction needs an xid to persist origin progress. */
		if (!pgsql_timestamptz_to_string(feGetCurrentTimestamp(),
										 timestamp, sizeof(timestamp)) ||
			!pgsql_begin(applyPgConn) ||
			!pgsql_execute(applyPgConn, "SELECT txid_current()") ||
			!worker_can_finish(worker) ||
			!stream_apply_commit(context, finishLSN, timestamp))
		{
			log_error("Failed to move replication origin \"%s\" to %X/%X",
					  context->origin, LSN_FORMAT_ARGS(finishLSN));
			return false;
		}
	}

	uint64_t durableLSN = InvalidXLogRecPtr;
	uint64_t minimumLSN = Max(context->previousLSN, finishLSN);
	if (!pgsql_replication_origin_progress(applyPgConn, context->origin, true,
										   &durableLSN))
	{
		return false;
	}
	if (durableLSN < minimumLSN)
	{
		log_error("Replication origin \"%s\" is flushed at %X/%X, below %X/%X",
				  context->origin, LSN_FORMAT_ARGS(durableLSN),
				  LSN_FORMAT_ARGS(minimumLSN));
		return false;
	}
	if (!worker_can_finish(worker) || !shared_publish(worker->progress, durableLSN))
	{
		return false;
	}
	worker->finished = true;
	return true;
}


static bool
worker_loop(ApplyWorker *worker)
{
	StreamApplyContext *context = worker->context;
	FollowShared *shared = worker->specs->shared;
	ApplyGroupLimits limits = apply_group_limits();
	bool loadedTarget = false;
	bool checkedTiming = false;

	for (;;)
	{
		if (getppid() != worker->parent)
		{
			log_error("Parent process %d exited during apply", worker->parent);
			return false;
		}
		bool stopping = stream_apply_stopping() || shared_load(&shared->stop) != 0;
		bool go = shared_load(&shared->go) != 0;
		if (!checkedTiming && go)
		{
			cdc_timing_open(&worker->timing, worker->index);
			checkedTiming = true;
		}
		bool running = !stopping && go && shared_load(&shared->holdGeneration) == 0 &&
					   shared_load(&shared->finishLSN) == 0;
		if (running && !loadedTarget)
		{
			/* Apply can wait for post-data while the origin is already acquired. */
			if (!stream_apply_load_target_relkinds(context))
			{
				return false;
			}
			loadedTarget = true;
		}
		if (running && shared_load(&shared->holdGeneration) == 0 &&
			!worker->hasRecord && !worker_next_record(worker))
		{
			return false;
		}

		bool own = worker->hasRecord && worker->assignment.worker == worker->index;
		WorkerDecision decision = {
			.stopping = stopping || stream_apply_stopping() || shared_load(
				&shared->stop) != 0,
			.go = go,
			.groupOpen = context->groupOpen,
			.groupLimit = context->groupTxns >= limits.txns ||
						  context->groupRows >= limits.rows ||
						  feGetCurrentTimestamp() - context->groupStart >= limits.ms *
						  1000LL ||
						  (own && worker->assignment.endLSN == context->groupBreakLSN),
			.groupBarrier = worker->groupBarrier,
			.hasRecord = worker->hasRecord,
			.assignedElsewhere = worker->hasRecord && !own,
			.waiting = own && worker_waits(worker, false),
			.barrier = own && worker->assignment.barrier,
			.holdGeneration = shared_load(&shared->holdGeneration),
			.acknowledgedHold = shared_load(&worker->progress->holdGeneration),
			.seq = worker->assignment.seq,
			.endLSN = worker->assignment.endLSN,
			.origin = context->previousLSN,
			.want = shared_load(&worker->progress->want),
			.lastSent = context->groupCursorLSN,
			.cut = shared_load(&shared->cut),
			.finishLSN = shared_load(&shared->finishLSN)
		};
		if (!decision.stopping && decision.go && decision.holdGeneration == 0 &&
			decision.finishLSN == 0 && !decision.groupOpen &&
			feGetCurrentTimestamp() - worker->lastSent >= APPLY_SPOOL_IDLE_PING_MS *
			1000LL)
		{
			if (!stream_apply_spool_ping(context))
			{
				return false;
			}
			worker->lastSent = feGetCurrentTimestamp();
			continue;
		}
		WorkerAction action = worker_next_action(&decision);

		switch (action)
		{
			case WORKER_STOP:
			{
				return true;
			}

			case WORKER_FORCE_COMMIT:
			case WORKER_COMMIT:
			{
				if (!worker_commit(worker))
				{
					return false;
				}
				worker->forcedCommits += action == WORKER_FORCE_COMMIT;
				break;
			}

			case WORKER_ACK_HOLD:
			{
				if (!decision.go)
				{
					/* A target restart can end the origin session while apply is gated. */
					PGSQL *target = &context->applyPgConn;
					uint64_t durable = InvalidXLogRecPtr;
					if (!pgsql_disable_pipeline_mode(target) ||
						!pgsql_replication_origin_progress(target, context->origin, true,
														   &durable) ||
						durable != context->previousLSN || !pgsql_enable_pipeline_mode(
							target))
					{
						log_error("Could not verify the held replication origin \"%s\"",
								  context->origin);
						return false;
					}
				}
				shared_store(&worker->progress->holdGeneration, decision.holdGeneration);
				break;
			}

			case WORKER_FINISH:
			{
				return worker_finish(worker, decision.finishLSN);
			}

			case WORKER_SKIP:
			{
				worker->hasRecord = false;
				break;
			}

			case WORKER_SEND:
			{
				if (!worker_send(worker, limits.rows))
				{
					return false;
				}
				break;
			}

			case WORKER_WAIT:
			case WORKER_IDLE:
			{
				if (action == WORKER_WAIT)
				{
					(void) worker_waits(worker, true);
				}
				worker_pause(worker, action == WORKER_WAIT);
				break;
			}
		}
	}
}


/* The fork caller must set the parent death signal on Linux before entering. */
bool
stream_apply_worker(StreamSpecs *specs, unsigned int index,
					const char *origin, pid_t parent)
{
	if (specs->shared == NULL || specs->sourceDB == NULL ||
		specs->sourceDB->db != NULL || specs->connStrings == NULL ||
		specs->walWorkers < 2 || specs->walWorkers > MAX_WAL_WORKERS ||
		index >= (unsigned int) specs->walWorkers || origin == NULL ||
		*origin == '\0' || strlen(origin) >= NAMEDATALEN || getppid() != parent)
	{
		log_error("Invalid single-slot apply worker setup");
		return false;
	}

	StreamApplyContext context = {
		.paths = specs->paths, .connStrings = specs->connStrings,
		.logSQL = specs->logSQL, .rawSpool = true, .parallelWorker = true
	};
	strlcpy(context.origin, origin, sizeof(context.origin));
	ApplyWorker worker = {
		.specs = specs, .context = &context, .progress = &specs->shared->workers[index],
		.index = index, .parent = parent, .assignments = { .fd = -1 }
	};

	bool cached = catalog_open_readonly(specs->sourceDB) && stream_transform_caches_init(
		specs);
	bool closed = catalog_close(specs->sourceDB);
	bool ready = cached && closed && stream_apply_spool_connect(&context);
	if (ready && context.previousLSN == InvalidXLogRecPtr)
	{
		log_error("Replication origin \"%s\" has no initial position", origin);
		ready = false;
	}
	worker.lastSent = feGetCurrentTimestamp();
	bool success = ready && pgsql_enable_pipeline_mode(&context.applyPgConn) &&
				   shared_publish(worker.progress, context.previousLSN) && worker_loop(
		&worker);

	worker_close_reader(&worker);
	shared_store(&worker.progress->sendingSeq, 0);
	(void) stream_apply_cleanup(&context);
	log_info("Worker stats: worker=%u target_commits=%" PRIu64 " idle_s=%.6f "
															   "wait_s=%.6f forced_commits=%"
			 PRIu64,
			 index, context.groupsCommitted, worker.idleSeconds,
			 worker.waitSeconds, worker.forcedCommits);
	if (worker.finished)
	{
		if (!worker_can_finish(&worker))
		{
			cdc_timing_close(&worker.timing, false);
			return false;
		}
		shared_store(&worker.progress->finished, 1);
	}
	cdc_timing_close(&worker.timing, success && worker.finished && worker.largeEndLSN ==
					 0);
	return success;
}


/*
 * stream_apply_replaydb is the main catchup loop for the SQLite-based CDC
 * pipeline.  It drives a transaction-oriented outer loop:
 *
 *   1. Fetch the next event (BEGIN or non-txn) from the replayDB.
 *   2. For BEGIN rows, send the full transaction into the open group, a
 *      target transaction that commits once it holds enough transactions,
 *      rows or time, or when the next one is not ready yet.
 *   3. For non-txn events (KEEPALIVE/SWITCH/ENDPOS), commit the group, then
 *      call stream_apply_sql().
 *
 * The outer query only returns BEGIN rows whose COMMIT has already been stored
 * (endlsn > cursor), so the loop never sees a half-written transaction.
 *
 * Three explicit guards before each transaction:
 *   Guard 1 – commitLSN <= cursor:       already applied, skip.
 *   Guard 2 – endpos < beginLSN:         endpos before this txn, stop;
 *             a WAL worker stops before any txn committing past endpos.
 *   Guard 3 – beginLSN < endpos < commitLSN: endpos is mid-transaction;
 *             we still apply the full transaction and stop afterwards.
 *
 * The loop exits when no more rows, endpos is reached, or a signal arrives.
 */
bool
stream_apply_replaydb(StreamSpecs *specs, StreamApplyContext *context)
{
	DatabaseCatalog *replayDB = specs->replayDB;

	if (replayDB == NULL || replayDB->db == NULL)
	{
		log_error("BUG: stream_apply_replaydb: replayDB is NULL");
		return false;
	}

	log_info("Applying CDC changes from replayDB \"%s\" after LSN %X/%X",
			 replayDB->dbfile,
			 LSN_FORMAT_ARGS(context->previousLSN));

	context->replayDB = replayDB;

	bool success = true;
	ReplayDBStmt s = { 0 };
	bool lock_held = false;

	/*
	 * pipe_rt[0] carries the out-of-band "receive done" lifecycle signal.
	 * When receive finishes it writes the final LSN and closes the write end.
	 * We select() on this fd while waiting for more replay rows, so we wake
	 * up immediately rather than sleeping 500 ms.
	 *
	 * In catchup-only mode (no live pipe) pipe_rd == -1 and we fall back to
	 * the sentinel.endpos / previousLSN comparison.
	 */
	int pipe_rd = (specs->pipe_rt[0] > 0) ? specs->pipe_rt[0] : -1;

	/*
	 * In-memory apply pipeline state.  Both data-processing stages update it as
	 * they work: the inline-transform hook (via specs->private.applyState) when
	 * it writes a complete transaction to replayDB, and the apply stage below
	 * when it commits one to the target.  Each iteration snapshots it before
	 * dispatching work and compares afterwards to decide progress.  It is
	 * checkpointed to sourceDB every APPLY_STATE_SYNC_EVERY iterations and once
	 * more at end of processing.
	 */
	PipelineStateEntry current = { 0 };
	strlcpy(current.process_name, "apply", sizeof(current.process_name));
	current.run_start_lsn = context->previousLSN;
	current.last_txn_end_lsn = context->previousLSN;
	current.run_end_lsn = context->previousLSN;

	specs->private.applyState = &current;

	int syncCounter = 0;
	int stalledPasses = 0;

	/* block on the pipe only after a pass that found nothing to do */
	bool idle = false;

	/* PGCOPYDB_APPLY_GROUP_TXNS=1 applies one source transaction per COMMIT */
	int groupMaxTxns = apply_group_limit("PGCOPYDB_APPLY_GROUP_TXNS", 100);
	int groupMaxRows = apply_group_limit("PGCOPYDB_APPLY_GROUP_ROWS", 10000);
	int groupMaxMs = apply_group_limit("PGCOPYDB_APPLY_GROUP_MS", 200);

	log_info("Applying up to %d transactions, %d rows or %d ms "
			 "per target transaction",
			 groupMaxTxns, groupMaxRows, groupMaxMs);

	context->groupOpen = false;
	context->groupCursorLSN = context->previousLSN;

	for (;;)
	{
		if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			/* the signal interrupts any query, a group COMMIT included */
			if (context->groupOpen)
			{
				log_info("Apply leaves %d transactions after %X/%X "
						 "uncommitted, the next run applies them again",
						 context->groupTxns,
						 LSN_FORMAT_ARGS(context->previousLSN));
				context->groupOpen = false;
				context->groupCursorLSN = context->previousLSN;
			}

			log_info("Apply process received a shutdown signal, stopping");
			break;
		}

		if (!context->groupOpen &&
			context->groupCursorLSN != context->previousLSN)
		{
			log_error("BUG: no group is open and its cursor %X/%X "
					  "is not previousLSN %X/%X",
					  LSN_FORMAT_ARGS(context->groupCursorLSN),
					  LSN_FORMAT_ARGS(context->previousLSN));
			success = false;
			break;
		}

		/* the next transaction to transform or apply commits after this */
		uint64_t cursorLSN =
			context->groupOpen ? context->groupCursorLSN : context->previousLSN;

		/* ── check for upstream-done signal ──────────────────────────── */
		if (!specs->upstream_done && pipe_rd >= 0)
		{
			fd_set rfds;
			FD_ZERO(&rfds);
			FD_SET(pipe_rd, &rfds);
			struct timeval tv = { .tv_sec = 0, .tv_usec = idle ? 100 * 1000 : 0 };

			int nready = select(pipe_rd + 1, &rfds, NULL, NULL, &tv);
			if (nready < 0 && errno != EINTR)
			{
				log_error("apply select() on pipe: %m");
				return false;
			}
			if (nready > 0 && FD_ISSET(pipe_rd, &rfds))
			{
				(void) stream_recv_upstream_done(specs, pipe_rd);
				pipe_rd = -1;

				/* use signal LSN as our endpos if not already set */
				if (context->endpos == InvalidXLogRecPtr &&
					specs->upstream_done_lsn != InvalidXLogRecPtr)
				{
					context->endpos = specs->upstream_done_lsn;
					log_info("Apply endpos set from receive signal: %X/%X",
							 LSN_FORMAT_ARGS(context->endpos));
				}
			}
		}

		idle = false;

		/*
		 * Lock the replayDB only while querying for the next event.
		 * This allows the inline transform (ld_store_iter_output in the
		 * "no rows" path above) to write new rows without contention,
		 * avoiding deadlock while apply sleeps waiting for more data.
		 */
		if (!semaphore_lock(&(replayDB->sema)))
		{
			/* errors have already been logged */
			return false;
		}
		lock_held = true;

		if (!ld_store_replay_next_event(replayDB,
										cursorLSN,
										context->keepaliveLSN,
										&s))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		if (s.action == STREAM_ACTION_UNKNOWN)
		{
			/*
			 * No more rows available in replayDB.  Release the lock so that
			 * the inline transform can write new rows, then attempt to
			 * transform more data from outputDB into replayDB.
			 */
			semaphore_unlock(&(replayDB->sema));
			lock_held = false;

			/*
			 * Replay is drained.  Snapshot the in-memory apply state, then
			 * dispatch the transform stage (outputDB -> replayDB).  The
			 * inline-transform hook updates `current` for every complete
			 * transaction it writes, so comparing against this snapshot tells
			 * us whether the transform stage made progress this pass.
			 *
			 * The call is safe to repeat: ld_store_iter_output only processes
			 * transactions committing above previousLSN and markers above
			 * keepaliveLSN, so a pass that hands over nothing changes nothing.
			 * Afterwards specs->private.midTxnEndpos may be set, meaning
			 * receive finished with an uncommitted transaction open.
			 */
			PipelineStateEntry before = current;

			if (!stream_transform_from_outputdb(specs,
												cursorLSN,
												context->keepaliveLSN))
			{
				/*
				 * A transform that keeps failing never produces the rest of
				 * the spool, and this loop reads "no new work" as "nothing
				 * left to do": swallowing the failure ends the run short of
				 * endpos and calls it a success.
				 */
				log_error("Failed to transform from outputDB, "
						  "see above for details");
				success = false;
				break;
			}

			/*
			 * A group grows while the transform hands over transactions.
			 * Everything below runs with no group open, so previousLSN is
			 * the cursor the transform just used.
			 */
			if (context->groupOpen)
			{
				if (!specs->private.midTxnEndpos &&
					stream_apply_state_progressed(&before, &current) &&
					feGetCurrentTimestamp() - context->groupStart < groupMaxMs * 1000LL)
				{
					continue;
				}

				if (!stream_apply_group_close(context, &current))
				{
					success = false;
					break;
				}
			}

			if (specs->private.midTxnEndpos)
			{
				log_notice("Apply: inline transform detected mid-transaction "
						   "endpos — endpos %X/%X fell inside an uncommitted "
						   "transaction; stopping at last commit %X/%X "
						   "(replay_lsn stays at last commit boundary)",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(context->previousLSN));

				/*
				 * Do NOT advance previousLSN to endpos: endpos is inside
				 * an uncommitted transaction and has no backing Postgres
				 * COMMIT.  Leave replay_lsn at the last real commit.
				 * follow_reached_endpos() detects completion via
				 * pipeline_state["apply"].run_state = 'done'.
				 */
				context->reachedEndPos = true;
				context->stopEndpos = context->endpos;
				(void) stream_apply_sync_sentinel(context, false);
				break;
			}

			if (!stream_apply_sync_sentinel(context, false))
			{
				log_warn("Failed to sync sentinel when caught up with replayDB");
			}

			/* Exit if endpos has been reached via previousLSN */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= context->previousLSN)
			{
				context->reachedEndPos = true;
				context->stopEndpos = context->endpos;
				log_notice("Apply reached end position %X/%X at LSN %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(context->previousLSN));
				break;
			}

			/*
			 * Driver invariant: if the transform stage produced new work this
			 * pass, loop back and apply it before deciding we are done.  This
			 * is precisely what prevents declaring "done" in the same
			 * iteration in which transform wrote a fully-committed transaction
			 * to replayDB (the bug that dropped the last transaction(s) when
			 * endpos landed on a commit boundary).
			 */
			if (stream_apply_state_progressed(&before, &current))
			{
				stalledPasses = 0;

				/* checkpoint progress to sourceDB once in a while */
				if ((++syncCounter % APPLY_STATE_SYNC_EVERY) == 0)
				{
					(void) pipeline_state_sync(specs->sourceDB, &current);
				}

				continue;
			}

			/*
			 * No new work from the transform stage.  What outputDB still holds,
			 * up to endpos when one is set, decides two things: whether the
			 * current CDC file may be retired, and whether the drain is
			 * finished.  Ask once.
			 *
			 * Only complete transactions count, so an endpos falling inside an
			 * open transaction still drains empty and the loop terminates.
			 */
			ReplayDBOutputMessage pending = { 0 };

			/* binds as INT64: UINT64_MAX would read as -1 and match nothing */
			uint64_t bound = context->endpos != InvalidXLogRecPtr
							 ? context->endpos
							 : INT64_MAX;

			if (!ld_store_lookup_output_complete_txn(specs->outputDB,
													 context->previousLSN,
													 bound,
													 &pending))
			{
				log_error("Failed to look up the transactions left to apply "
						  "in outputDB, see above for details");
				success = false;
				break;
			}

			/*
			 * Receive rotates to a new output.db once it has closed the current
			 * one (done_time_epoch IS NOT NULL in cdc_files); follow it rather
			 * than spin.  Not while this file still holds committed work, with
			 * or without an endpos: later passes read only the next file, so
			 * moving on would skip that work for good, and a drain to endpos
			 * would report success.  Receive only closes a file it has finished
			 * writing, so this cannot wait on rows that never arrive.
			 */
			if (pending.lsn == InvalidXLogRecPtr)
			{
				bool advanced = false;

				if (!ld_store_advance_cdc_files(specs, &advanced))
				{
					log_warn("Failed to check/advance CDC file rotation, "
							 "will retry");

					/* non-fatal — try again next iteration */
				}
				else if (advanced)
				{
					/*
					 * Successfully switched to the next output.db/replay.db
					 * pair.  Update local aliases so this loop iteration
					 * processes the new file.
					 */
					replayDB = specs->replayDB;
					context->replayDB = replayDB;
					stalledPasses = 0;
					continue;
				}
			}

			/*
			 * Receive being finished is necessary to stop here, and not
			 * sufficient: the transform hands over one unit per pass and a
			 * KEEPALIVE unit reports no transaction progress, so "this pass
			 * produced nothing" says nothing about what is still spooled.  The
			 * lookup above answers that; this only decides who asked.
			 *
			 * In FOLLOW mode the upstream_done flag signals receive completion;
			 * in CATCHUP mode (no pipe) consult receive's pipeline_state row.
			 * A WAL worker consults it too: receive records done without a
			 * signal when a signal stopped it short of endpos, or endpos moved
			 * past its stop record in its last flush.
			 */
			if (context->endpos != InvalidXLogRecPtr)
			{
				bool receive_done = specs->upstream_done;

				if (!receive_done && (pipe_rd < 0 || specs->walWorker))
				{
					/* Catchup mode: consult the durable pipeline_state record */
					PipelineStateEntry ts = { 0 };

					if (pipeline_state_get(specs->sourceDB,
										   "receive", &ts) &&
						ts.process_name[0] != '\0' &&
						strcmp(ts.run_state, "done") == 0)
					{
						receive_done = true;
					}
				}

				if (receive_done && pending.lsn == InvalidXLogRecPtr)
				{
					log_notice("Apply: receive is done and outputDB holds "
							   "no complete transaction committing at or "
							   "below endpos %X/%X, stopping at last "
							   "commit %X/%X",
							   LSN_FORMAT_ARGS(context->endpos),
							   LSN_FORMAT_ARGS(context->previousLSN));

					context->reachedEndPos = true;
					context->stopEndpos = context->endpos;
					(void) stream_apply_sync_sentinel(context, false);
					break;
				}

				/*
				 * Committed work is still spooled below endpos and nothing has
				 * come through the pipeline for a while.  Fail rather than
				 * spin, and above all rather than report a cutover that
				 * dropped those transactions.
				 */
				if (pending.lsn != InvalidXLogRecPtr &&
					(receive_done || context->endPosRecordSeen) &&
					++stalledPasses >= APPLY_DRAIN_STALL_LIMIT)
				{
					log_error("Apply is stuck draining: %d passes moved "
							  "nothing while outputDB still holds xid %u "
							  "committing at %X/%X, at or below endpos "
							  "%X/%X, with apply at %X/%X",
							  stalledPasses,
							  pending.xid,
							  LSN_FORMAT_ARGS(pending.lsn),
							  LSN_FORMAT_ARGS(context->endpos),
							  LSN_FORMAT_ARGS(context->previousLSN));

					success = false;
					break;
				}
			}

			/*
			 * Not caught up yet.  In pipe mode the select() ceiling gives
			 * ≤100 ms latency; with no pipe left to wait on, sleep briefly so
			 * a count of idle passes is also a wall-clock bound.  Passes that
			 * produced work have already continued above.
			 */
			if (pipe_rd < 0)
			{
				pg_usleep(100 * 1000);  /* 100 ms */
			}
			idle = true;
			continue;
		}

		/*
		 * We have a row to process. Release the lock now since we've already
		 * fetched the row data. This allows transform to keep writing while
		 * we apply the row.
		 */
		semaphore_unlock(&(replayDB->sema));
		lock_held = false;

		/*
		 * The pipeline moved: the transform put this row in replayDB and the
		 * apply is taking it.  A KEEPALIVE row reaches this point too, and it
		 * changes no transaction state, so the drain bound would otherwise
		 * count an idle source's keepalives as a stall.
		 */
		stalledPasses = 0;

		if (s.action == STREAM_ACTION_BEGIN)
		{
			uint64_t beginLSN = s.lsn;
			uint64_t commitLSN = s.endlsn;
			uint32_t xid = s.xid;
			uint64_t begin_id = s.id;

			/* Guard 1: already applied — should not happen given the query,
			 * but be safe on restart edge cases. */
			if (commitLSN <= cursorLSN)
			{
				log_debug("Skip already-applied txn %u commitLSN %X/%X "
						  "<= cursor %X/%X",
						  xid,
						  LSN_FORMAT_ARGS(commitLSN),
						  LSN_FORMAT_ARGS(cursorLSN));
				continue;
			}

			/*
			 * Per transaction, as when each one commits on its own: an endpos
			 * set while the group is open must keep later members out.
			 */
			if (context->groupOpen)
			{
				CopyDBSentinel sentinel = { 0 };

				/* as stream_apply_sync_sentinel: keep the last endpos */
				if (sentinel_get(context->sourceDB, &sentinel))
				{
					context->endpos = sentinel.endpos;
				}
				else
				{
					log_warn("Failed to read endpos from the sentinel, "
							 "keeping %X/%X",
							 LSN_FORMAT_ARGS(context->endpos));
				}
			}

			/*
			 * Guard 2: endpos lies entirely before this transaction. A WAL
			 * worker cuts at the commit LSN, the same for every worker: each
			 * stream has its own BEGIN position for one source transaction.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				(context->endpos < beginLSN ||
				 (specs->walWorker && context->endpos < commitLSN)))
			{
				if (context->groupOpen &&
					!stream_apply_group_close(context, &current))
				{
					success = false;
					break;
				}

				context->reachedEndPos = true;
				context->stopEndpos = context->endpos;

				log_notice("Apply reached end position %X/%X before "
						   "xid %u beginLSN %X/%X — stopping at "
						   "last commit %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   xid,
						   LSN_FORMAT_ARGS(beginLSN),
						   LSN_FORMAT_ARGS(context->previousLSN));

				/*
				 * Do NOT advance previousLSN to endpos.  endpos is between
				 * two transactions and has no backing Postgres COMMIT.
				 * Leave replay_lsn at the last real commit so the Postgres
				 * origin position remains accurate.
				 *
				 * follow_reached_endpos() detects this case via its secondary
				 * pipeline_state check (both transform and apply 'done').
				 */
				(void) stream_apply_sync_sentinel(context, false);
				break;
			}

			/*
			 * Guard 3: endpos falls mid-transaction.
			 *
			 * beginLSN < endpos < commitLSN means the endpos checkpoint was
			 * set to a WAL position inside this uncommitted transaction.  We
			 * must apply the full transaction (cannot partially apply it), so
			 * we do not stop here.  After the commit we will set reachedEndPos.
			 *
			 * Note: when beginLSN == commitLSN (single-DML autocommit) the
			 * strict inequalities make this condition false — correct, since
			 * there is no "inside" the transaction to straddle.
			 *
			 * A WAL worker never gets here: Guard 2 stopped it before.
			 */
			bool midTxnEndpos =
				context->endpos != InvalidXLogRecPtr &&
				beginLSN < context->endpos &&
				context->endpos < commitLSN;

			if (midTxnEndpos)
			{
				log_notice("Apply endpos %X/%X falls mid-transaction "
						   "(xid %u begin %X/%X commit %X/%X); "
						   "applying full transaction then stopping",
						   LSN_FORMAT_ARGS(context->endpos),
						   xid,
						   LSN_FORMAT_ARGS(beginLSN),
						   LSN_FORMAT_ARGS(commitLSN));
			}

			/* a member that could not join the last group starts a new one */
			if (context->groupOpen &&
				commitLSN == context->groupBreakLSN &&
				!stream_apply_group_close(context, &current))
			{
				success = false;
				break;
			}

			/* Record (in-memory) that a transaction is about to be applied. */
			current.last_xid = xid;
			current.last_txn_begin_lsn = beginLSN;
			current.last_txn_end_lsn = InvalidXLogRecPtr;
			current.last_txn_complete = false;
			current.last_txn_processed = false;

			if (!context->groupOpen &&
				!stream_apply_group_open(context, applySettingsSync))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			bool degrade = false;

			if (!stream_apply_txn_body(context, xid, begin_id, commitLSN, &degrade))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			/* fetch this member again: the group closes before it */
			if (degrade)
			{
				context->groupBreakLSN = commitLSN;
				continue;
			}

			/* a ROLLBACK row in the first member rolled the group back */
			if (!context->groupOpen)
			{
				continue;
			}

			current.last_txn_end_lsn = commitLSN;
			current.last_txn_complete = true;

			/* the endpos transaction is always the last member */
			bool closeGroup =
				(context->endpos != InvalidXLogRecPtr &&
				 context->endpos <= commitLSN) ||
				context->groupTxns >= groupMaxTxns ||
				context->groupRows >= groupMaxRows ||
				feGetCurrentTimestamp() - context->groupStart >= groupMaxMs * 1000LL;

			if (!closeGroup)
			{
				continue;
			}

			if (!stream_apply_group_close(context, &current))
			{
				/* errors have already been logged */
				success = false;
				break;
			}

			/* After commit: check if endpos has been reached. */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= context->previousLSN)
			{
				context->reachedEndPos = true;
				context->stopEndpos = context->endpos;

				log_notice("Apply reached end position %X/%X after "
						   "committing xid %u at %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   xid,
						   LSN_FORMAT_ARGS(context->previousLSN));

				/*
				 * Do NOT push previousLSN up to endpos here. It is published
				 * as the sentinel replay_lsn, and overwriting it reports work
				 * the apply did not do. follow_reached_endpos() check (b)
				 * already ends the loop from the apply exiting run_state=done
				 * when endpos falls between or inside transactions.
				 */
				(void) stream_apply_sync_sentinel(context, false);
				break;
			}
		}
		else
		{
			/* a KEEPALIVE commits with the origin at previousLSN */
			if (context->groupOpen &&
				!stream_apply_group_close(context, &current))
			{
				success = false;
				break;
			}

			/*
			 * Non-transactional event: KEEPALIVE only.
			 * ENDPOS rows no longer appear in the replay table.
			 * SWITCH is no longer emitted by the pipeline.
			 */
			LogicalMessageMetadata metadata = { 0 };

			metadata.action = s.action;
			metadata.xid = s.xid;
			metadata.lsn = s.lsn;

			if (!IS_EMPTY_STRING_BUFFER(s.timestamp))
			{
				strlcpy(metadata.timestamp, s.timestamp,
						sizeof(metadata.timestamp));
			}

			if (!stream_apply_sql(context, &metadata, ""))
			{
				log_error("Failed to apply replayDB event (action %c, LSN %X/%X)",
						  s.action,
						  LSN_FORMAT_ARGS(s.lsn));
				success = false;
				break;
			}

			if (s.action == STREAM_ACTION_KEEPALIVE)
			{
				/*
				 * The row is consumed now, whichever way the handler took it,
				 * and the query must not hand it back.  The cursor lives here
				 * rather than in previousLSN, which selects the transactions
				 * still to apply.
				 */
				context->keepaliveLSN = s.lsn;

				bool findDurableLSN = false;

				if (!stream_apply_sync_sentinel(context, findDurableLSN))
				{
					log_warn("Failed to sync sentinel at LSN %X/%X, "
							 "will retry on next iteration",
							 LSN_FORMAT_ARGS(context->previousLSN));
				}

				/* record progress in the in-memory apply state */
				current.run_end_lsn = context->previousLSN;
			}

			/*
			 * A KEEPALIVE at or past endpos does not end the run on its own.
			 * The walEnd it carries can sit ahead of transactions the server
			 * has not decoded yet, and those still commit below endpos and
			 * belong to this migration.  Termination is decided in the drained
			 * path above: receive done, and nothing complete left in outputDB
			 * below endpos.
			 */
		}
	}

	if (lock_held)
	{
		(void) semaphore_unlock(&(replayDB->sema));
	}

	/* publish the replay_lsn that the once-a-second limit still holds back */
	context->sentinelSyncTime = 0;
	(void) stream_apply_sync_sentinel(context, false);

	log_info("Applied %lld transactions in %lld target transactions",
			 (long long) context->groupedTxnsCommitted,
			 (long long) context->groupsCommitted);

	/* enforce a final durable checkpoint of the in-memory apply state */
	(void) pipeline_state_sync(specs->sourceDB, &current);
	specs->private.applyState = NULL;

	return success;
}


/*
 * stream_apply_commit commits the open target transaction with the origin at
 * lsn. A failed COMMIT leaves the origin at previousLSN.
 */
static bool
stream_apply_commit(StreamApplyContext *context, uint64_t lsn, char *timestamp)
{
	char originLSN[PG_LSN_MAXLENGTH] = { 0 };
	char rewindLSN[PG_LSN_MAXLENGTH] = { 0 };

	sformat(originLSN, sizeof(originLSN), "%X/%X", LSN_FORMAT_ARGS(lsn));
	sformat(rewindLSN, sizeof(rewindLSN), "%X/%X",
			LSN_FORMAT_ARGS(context->previousLSN));

	return pgsql_replication_origin_xact_commit(&(context->applyPgConn),
												context->origin,
												originLSN,
												timestamp,
												rewindLSN);
}


/*
 * stream_apply_group_open opens the target transaction that the next source
 * transactions (the group members) are applied in, with settings on it.
 */
static bool
stream_apply_group_open(StreamApplyContext *context, GUC *settings)
{
	PGSQL *applyPgConn = &(context->applyPgConn);

	if (!pgsql_begin(applyPgConn))
	{
		/* errors have already been logged */
		return false;
	}

	/* a worker that set every setting on its session passes none here */
	if (settings != NULL && !pgsql_set_gucs(applyPgConn, settings))
	{
		/* errors have already been logged */
		(void) pgsql_execute(applyPgConn, "ROLLBACK");
		return false;
	}

	context->groupOpen = true;
	context->groupCursorLSN = context->previousLSN;
	context->groupTxns = 0;
	context->groupRows = 0;
	context->groupStart = feGetCurrentTimestamp();

	context->transactionInProgress = true;
	context->reachedStartPos = true;
	context->continuedTxn = false;

	return true;
}


/*
 * stream_apply_group_rollback discards the open group on the client side. No
 * origin setup has been sent, so the origin stays at previousLSN.
 */
static bool
stream_apply_group_rollback(StreamApplyContext *context)
{
	context->groupOpen = false;
	context->groupCursorLSN = context->previousLSN;
	context->transactionInProgress = false;

	return pgsql_execute(&(context->applyPgConn), "ROLLBACK");
}


/*
 * stream_apply_group_commit commits the open group with the origin at the last
 * member's commit LSN. A refused COMMIT rewinds the origin to previousLSN, the
 * LSN before the group, and none of the group's rows stay on the target.
 */
static bool
stream_apply_group_commit(StreamApplyContext *context)
{
	log_debug("COMMIT %d transactions, xid %u to %u, LSN %X/%X",
			  context->groupTxns,
			  context->groupFirstXid,
			  context->groupLastXid,
			  LSN_FORMAT_ARGS(context->groupCursorLSN));

	context->groupOpen = false;
	context->transactionInProgress = false;

	if (!stream_apply_commit(context,
							 context->groupCursorLSN,
							 context->groupLastTs))
	{
		log_error("Failed to commit %d transactions, xid %u to %u, "
				  "committing after %X/%X up to %X/%X",
				  context->groupTxns,
				  context->groupFirstXid,
				  context->groupLastXid,
				  LSN_FORMAT_ARGS(context->previousLSN),
				  LSN_FORMAT_ARGS(context->groupCursorLSN));
		context->groupCursorLSN = context->previousLSN;
		return false;
	}

	context->previousLSN = context->groupCursorLSN;
	context->groupsCommitted++;
	context->groupedTxnsCommitted += context->groupTxns;
	return true;
}


static bool
stream_apply_group_close(StreamApplyContext *context, PipelineStateEntry *current)
{
	if (!stream_apply_group_commit(context))
	{
		return false;
	}

	/* the transform may have recorded a later transaction since */
	if (current->last_txn_end_lsn == context->previousLSN)
	{
		current->last_txn_processed = true;
	}

	current->run_end_lsn = context->previousLSN;

	if (!stream_apply_sync_sentinel(context, false))
	{
		log_warn("Failed to sync sentinel after xid %u at %X/%X, "
				 "will retry on next iteration",
				 context->groupLastXid,
				 LSN_FORMAT_ARGS(context->previousLSN));
	}

	return true;
}


/*
 * stream_apply_txn_body sends the rows of one committed source transaction
 * into the open group. A member after the first that holds a ROLLBACK row or
 * a TRUNCATE (which deferred trigger events of earlier members can refuse)
 * sends nothing more and sets *degrade, and the caller starts a new group with
 * it. When rows of the member were already sent, the group is rolled back.
 */
static bool
stream_apply_txn_body(StreamApplyContext *context,
					  uint32_t xid,
					  uint64_t begin_id,
					  uint64_t commitLSN,
					  bool *degrade)
{
	DatabaseCatalog *replayDB = context->replayDB;
	ApplyTxnState state = { 0 };

	*degrade = false;

	ReplayDBReplayTxnIterator iter = { 0 };

	iter.catalog = replayDB;
	iter.xid = xid;
	iter.begin_id = begin_id;

	if (!ld_store_iter_replay_txn_init(&iter))
	{
		/* errors have already been logged */
		(void) stream_apply_group_rollback(context);
		return false;
	}

	(void) stream_apply_txn_init(&state, context, xid, commitLSN);

	bool success = true;

	while (!state.done)
	{
		if (!ld_store_iter_replay_txn_next(&iter))
		{
			/* errors have already been logged */
			success = false;
			break;
		}

		ReplayDBStmt *s = iter.current;

		if (s == NULL)
		{
			log_error("BUG: stream_apply_txn_body: no COMMIT/ROLLBACK row "
					  "found for xid %u (begin_id %lld commitLSN %X/%X)",
					  xid, (long long) begin_id,
					  LSN_FORMAT_ARGS(commitLSN));
			success = false;
			break;
		}

		if (!stream_apply_txn_stmt(&state, s))
		{
			/* errors have already been logged */
			success = false;
			break;
		}
	}

	(void) ld_store_iter_replay_txn_finish(&iter);

	*degrade = state.degrade;

	return stream_apply_txn_end(&state, success);
}


/* stream_apply_txn_init starts a member of the open group */
static void
stream_apply_txn_init(ApplyTxnState *state, StreamApplyContext *context,
					  uint32_t xid, uint64_t commitLSN)
{
	*state = (ApplyTxnState) {
		.context = context,
		.xid = xid,
		.commitLSN = commitLSN
	};
}


/*
 * stream_apply_txn_stmt sends one statement of the member into the open group,
 * and sets state->done at the row that ends it: its COMMIT, a ROLLBACK, or the
 * row that makes the group degrade.
 */
static bool
stream_apply_txn_stmt(ApplyTxnState *state, ReplayDBStmt *s)
{
	StreamApplyContext *context = state->context;
	PGSQL *applyPgConn = &(context->applyPgConn);

	if (s->action == STREAM_ACTION_BEGIN)
	{
		/* skip: the outer loop already processed this */
		return true;
	}

	if (s->action == STREAM_ACTION_COMMIT)
	{
		strlcpy(state->commitTimestamp, s->timestamp,
				sizeof(state->commitTimestamp));
		state->done = true;
		return true;
	}

	if ((s->action == STREAM_ACTION_ROLLBACK ||
		 s->action == STREAM_ACTION_TRUNCATE) &&
		context->groupTxns > 0)
	{
		log_info("Transaction %u (%X/%X) holds a %s after %d of its rows: "
				 "%s the %d transactions before it in their own "
				 "target transaction",
				 state->xid, LSN_FORMAT_ARGS(state->commitLSN),
				 s->action == STREAM_ACTION_ROLLBACK ? "ROLLBACK" : "TRUNCATE",
				 state->rows,
				 state->rows > 0 ? "rolling back and re-applying" : "committing",
				 context->groupTxns);
		state->degrade = true;
		state->done = true;
		return true;
	}

	if (s->action == STREAM_ACTION_ROLLBACK)
	{
		/*
		 * Rolled-back transactions are normally not emitted by logical
		 * decoding, but handle defensively.  We abort the target
		 * transaction and leave previousLSN unchanged.
		 */
		log_notice("Rolling back transaction %u (rollback LSN %X/%X)",
				   state->xid, LSN_FORMAT_ARGS(s->lsn));
		state->rolledBack = true;
		state->done = true;
		return true;
	}

	/* DML row (INSERT / UPDATE / DELETE / TRUNCATE) */
	++state->rows;
	state->hasTruncate |= s->action == STREAM_ACTION_TRUNCATE;

	/*
	 * If the target relation is a materialized view, skip the DML and
	 * issue REFRESH MATERIALIZED VIEW on the first occurrence.  REFRESH
	 * is queued into the pipeline immediately (no CONCURRENTLY, so it
	 * runs inside the open transaction), so the server starts executing it
	 * while the client continues reading the rest of the DML rows.
	 * Subsequent DML rows for the same matview are silently skipped using
	 * the sentRefresh deduplication hash.
	 */
	if (s->action != STREAM_ACTION_TRUNCATE &&
		context->targetRelkindCache != NULL &&
		!IS_EMPTY_STRING_BUFFER(s->nspname))
	{
		TargetRelkind lookupKey = { 0 };
		strlcpy(lookupKey.nspname, s->nspname, sizeof(lookupKey.nspname));
		strlcpy(lookupKey.relname, s->relname, sizeof(lookupKey.relname));

		unsigned keylen =
			offsetof(TargetRelkind, relname) +
			sizeof(lookupKey.relname) -
			offsetof(TargetRelkind, nspname);

		TargetRelkind *found = NULL;

		HASH_FIND(hh, context->targetRelkindCache,
				  lookupKey.nspname, keylen, found);

		if (found != NULL && found->relkind == 'm')
		{
			TargetRelkind *sent = NULL;

			HASH_FIND(hh, state->sentRefresh, lookupKey.nspname, keylen, sent);

			if (sent == NULL)
			{
				/*
				 * First DML row for this matview in this transaction:
				 * send REFRESH now into the pipeline so the server starts
				 * working on it immediately.
				 */
				char refreshSQL[BUFSIZE] = { 0 };

				sformat(refreshSQL, sizeof(refreshSQL),
						"REFRESH MATERIALIZED VIEW %s.%s",
						s->nspname, s->relname);

				log_info("Refreshing materialized view %s.%s (xid %u)",
						 s->nspname, s->relname, state->xid);

				if (!pgsql_execute(applyPgConn, refreshSQL))
				{
					log_error("Failed to queue REFRESH for %s.%s",
							  s->nspname, s->relname);
					return false;
				}

				sent = (TargetRelkind *) calloc(1, sizeof(TargetRelkind));

				if (sent == NULL)
				{
					log_error(ALLOCATION_FAILED_ERROR);
					return false;
				}

				strlcpy(sent->nspname, s->nspname, sizeof(sent->nspname));
				strlcpy(sent->relname, s->relname, sizeof(sent->relname));
				sent->relkind = 'm';

				HASH_ADD(hh, state->sentRefresh, nspname, keylen, sent);
			}

			/* skip the DML row: REFRESH covers the matview update */
			return true;
		}
	}

	return stream_apply_dml(context, s);
}


/*
 * stream_apply_txn_end closes the member: it rolls the group back when rows
 * were sent that cannot stay, and counts the member into the group otherwise.
 */
static bool
stream_apply_txn_end(ApplyTxnState *state, bool success)
{
	StreamApplyContext *context = state->context;

	/* free the per-transaction sent-REFRESH dedup set */
	TargetRelkind *pr, *prTmp;

	HASH_ITER(hh, state->sentRefresh, pr, prTmp)
	{
		HASH_DEL(state->sentRefresh, pr);
		free(pr);
	}

	if (!success || state->rolledBack || (state->degrade && state->rows > 0))
	{
		bool rollbackSent = stream_apply_group_rollback(context);

		return success && rollbackSent;
	}

	if (state->degrade)
	{
		return true;
	}

	if (IS_EMPTY_STRING_BUFFER(state->commitTimestamp))
	{
		TimestampTz now = feGetCurrentTimestamp();

		(void) pgsql_timestamptz_to_string(now,
										   state->commitTimestamp,
										   sizeof(state->commitTimestamp));
	}

	if (context->groupTxns == 0)
	{
		context->groupFirstXid = state->xid;
	}

	context->groupLastXid = state->xid;
	context->groupCursorLSN = state->commitLSN;
	strlcpy(context->groupLastTs, state->commitTimestamp,
			sizeof(context->groupLastTs));
	context->groupTxns++;
	context->groupRows += state->rows;

	return true;
}


/*
 * stream_apply_truncate executes a TRUNCATE as stream_write_truncate wrote it,
 * minus ONLY before each relation that is partitioned on the target, because
 * Postgres refuses TRUNCATE ONLY on a partitioned table.
 */
static bool
stream_apply_truncate(StreamApplyContext *context, const char *sql)
{
	const char prefix[] = "TRUNCATE ";
	const char only[] = "ONLY ";
	const char *p = sql;
	PQExpBuffer buf = createPQExpBuffer();

	if (strncmp(p, prefix, strlen(prefix)) == 0)
	{
		p += strlen(prefix);
		appendPQExpBufferStr(buf, prefix);

		for (;;)
		{
			bool isOnly = strncmp(p, only, strlen(only)) == 0;
			const char *qname = isOnly ? p + strlen(only) : p;
			bool inQuote = false;

			for (p = qname; *p != '\0'; p++)
			{
				if (*p == '"')
				{
					inQuote = !inQuote;
				}
				else if (!inQuote &&
						 (*p == ',' || *p == ';' || isspace((unsigned char) *p)))
				{
					break;
				}
			}

			char *name = strndup(qname, p - qname);
			char relkind = '\0';

			if (name == NULL)
			{
				log_error(ALLOCATION_FAILED_ERROR);
				destroyPQExpBuffer(buf);
				return false;
			}

			/* applyPgConn is in pipeline mode, which cannot read a result here */
			if (isOnly &&
				!pgsql_get_table_relkind(&(context->controlPgConn), name, &relkind))
			{
				if (context->parallelWorker)
				{
					free(name);
					destroyPQExpBuffer(buf);
					return false;
				}
				log_warn("Could not resolve relkind for replicated "
						 "TRUNCATE on \"%s\"; replaying as TRUNCATE ONLY. "
						 "If the target is partitioned, Postgres will "
						 "reject this statement.",
						 name);
			}

			appendPQExpBuffer(buf, "%s%s",
							  isOnly && relkind != 'p' ? only : "",
							  name);
			free(name);

			if (*p != ',')
			{
				break;
			}

			appendPQExpBufferStr(buf, ", ");

			for (++p; *p == ' '; p++)
			{ }
		}
	}

	/* the rest is " RESTART IDENTITY" when the source used it */
	appendPQExpBufferStr(buf, p);

	/* chomp the final semi-colon that a SQL file carries */
	if (buf->len > 0 && buf->data[buf->len - 1] == ';')
	{
		buf->data[--buf->len] = '\0';
	}

	if (PQExpBufferBroken(buf))
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(buf);
		return false;
	}

	bool success = pgsql_execute(&(context->applyPgConn), buf->data);

	destroyPQExpBuffer(buf);

	return success;
}


/*
 * stream_apply_prepare prepares a statement as ld_transform wrote it, minus
 * the ONLY of an UPDATE or DELETE whose relation is partitioned on the target,
 * where ONLY matches no row.
 */
static bool
stream_apply_prepare(StreamApplyContext *context, const char *name,
					 const char *sql)
{
	const char *prefixes[] = { "UPDATE ONLY ", "DELETE FROM ONLY " };
	const char only[] = "ONLY ";
	const char subselect[] = "(SELECT tableoid, ctid FROM ONLY ";

	for (int i = 0; i < 2; i++)
	{
		if (strncmp(sql, prefixes[i], strlen(prefixes[i])) != 0)
		{
			continue;
		}

		/* the text holds $n parameters only, so unquoted words are our own */
		const char *qname = sql + strlen(prefixes[i]);
		const char *p = qname;
		bool inQuote = false;

		for (; *p != '\0' && (inQuote || *p != ' '); p++)
		{
			if (*p == '"')
			{
				inQuote = !inQuote;
			}
		}

		char *relation = strndup(qname, p - qname);
		char relkind = '\0';

		if (relation == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}

		/* applyPgConn is in pipeline mode, which cannot read a result here */
		if (!pgsql_get_table_relkind(&(context->controlPgConn), relation,
									 &relkind))
		{
			log_error("Failed to resolve the relkind of \"%s\" on the target",
					  relation);
			free(relation);
			return false;
		}

		free(relation);

		if (relkind != 'p')
		{
			break;
		}

		/* the ctid subselect of a table without a key names it again */
		const char *sub = p;

		for (inQuote = false; *sub != '\0'; sub++)
		{
			if (*sub == '"')
			{
				inQuote = !inQuote;
			}
			else if (!inQuote &&
					 strncmp(sub, subselect, strlen(subselect)) == 0)
			{
				break;
			}
		}

		PQExpBuffer buf = createPQExpBuffer();
		int verbLen = strlen(prefixes[i]) - strlen(only);

		appendPQExpBuffer(buf, "%.*s", verbLen, sql);

		if (*sub == '\0')
		{
			appendPQExpBufferStr(buf, qname);
		}
		else
		{
			int keptLen = (sub - qname) + strlen(subselect) - strlen(only);

			appendPQExpBuffer(buf, "%.*s%s",
							  keptLen, qname,
							  sub + strlen(subselect));
		}

		if (PQExpBufferBroken(buf))
		{
			log_error(ALLOCATION_FAILED_ERROR);
			destroyPQExpBuffer(buf);
			return false;
		}

		bool success = pgsql_prepare(&(context->applyPgConn), name, buf->data,
									 0, NULL);

		destroyPQExpBuffer(buf);

		return success;
	}

	return pgsql_prepare(&(context->applyPgConn), name, sql, 0, NULL);
}


/*
 * stream_apply_prepared returns the entry of the statement that the apply is
 * about to send, and isNew when it still has to be prepared.
 *
 * On the raw path a hit must also match the statement text: the hash of a
 * statement is a hash, so two texts can share one, and running the second
 * under the name of the first would apply the wrong rows. The SQLite path
 * keeps the lookup by hash alone of 9d8b660.
 */
bool
stream_apply_prepared(StreamApplyContext *context, uint32_t hash,
					  const char *sql, PreparedStmt **entry, bool *isNew)
{
	PreparedStmt *head = NULL;
	int texts = 0;

	HASH_FIND(hh, context->preparedStmt, &hash, sizeof(hash), head);

	for (PreparedStmt *stmt = head; stmt != NULL; stmt = stmt->next)
	{
		texts++;

		if (!context->rawSpool ||
			(sql != NULL && stmt->sql != NULL && streq(stmt->sql, sql)))
		{
			*entry = stmt;
			*isNew = !stmt->prepared;

			return true;
		}
	}

	PreparedStmt *stmt = (PreparedStmt *) calloc(1, sizeof(PreparedStmt));

	if (stmt == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	stmt->hash = hash;

	if (texts == 0)
	{
		sformat(stmt->name, sizeof(stmt->name), "%x", hash);
	}
	else
	{
		sformat(stmt->name, sizeof(stmt->name), "%x_%d", hash, texts);
	}

	if (context->rawSpool && sql != NULL)
	{
		stmt->sql = strdup(sql);

		if (stmt->sql == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			free(stmt);
			return false;
		}
	}

	/* the hash table holds the head of the chain of one hash */
	if (head == NULL)
	{
		HASH_ADD(hh, context->preparedStmt, hash, sizeof(hash), stmt);
	}
	else
	{
		stmt->next = head->next;
		head->next = stmt;
	}

	*entry = stmt;
	*isNew = true;

	return true;
}


/*
 * stream_apply_dml applies a single DML row (INSERT/UPDATE/DELETE/TRUNCATE)
 * to the target database.  The transaction must already be open.
 *
 * INSERT/UPDATE/DELETE use the PREPARE-once-per-hash + EXECUTE pattern.
 * TRUNCATE is executed directly, see stream_apply_truncate.
 *
 * Rows with a NULL stmt and zero hash (generated-column degenerate rows) are
 * silently skipped.
 */
static bool
stream_apply_dml(StreamApplyContext *context, ReplayDBStmt *s)
{
	PGSQL *applyPgConn = &(context->applyPgConn);

	if (s->action == STREAM_ACTION_TRUNCATE)
	{
		return stream_apply_truncate(context, s->stmt != NULL ? s->stmt : "");
	}

	/* INSERT / UPDATE / DELETE */

	if (s->stmt == NULL && s->hash == 0)
	{
		/* degenerate row (e.g. UPDATE on a generated column) — skip */
		return true;
	}

	PreparedStmt *stmt = NULL;
	bool isNew = false;

	if (!stream_apply_prepared(context, s->hash, s->stmt, &stmt, &isNew))
	{
		/* errors have already been logged */
		return false;
	}

	if (isNew)
	{
		if (!stream_apply_prepare(context, stmt->name, s->stmt))
		{
			/* errors have already been logged */
			return false;
		}

		stmt->prepared = true;
	}

	if (s->data != NULL)
	{
		JSON_Value *js = json_parse_string(s->data);

		if (json_value_get_type(js) != JSONArray)
		{
			log_error("Failed to parse DML args array: %s", s->data);
			json_value_free(js);
			return false;
		}

		JSON_Array *jsArray = json_value_get_array(js);
		int count = json_array_get_count(jsArray);

		/* an all-NULL old row has no parameters, it must still run */
		const char **paramValues = NULL;

		if (count > 0)
		{
			paramValues = (const char **) calloc(count, sizeof(char *));

			if (paramValues == NULL)
			{
				log_error(ALLOCATION_FAILED_ERROR);
				json_value_free(js);
				return false;
			}

			for (int i = 0; i < count; i++)
			{
				paramValues[i] = json_array_get_string(jsArray, i);
			}
		}

		if (!pgsql_execute_prepared(applyPgConn, stmt->name,
									count, paramValues,
									NULL, NULL))
		{
			/* errors have already been logged */
			free(paramValues);
			json_value_free(js);
			return false;
		}

		free(paramValues);
		json_value_free(js);
	}

	return true;
}


/*
 * stream_apply_setup does the required setup for then starting to catchup or
 * to replay changes from the SQL input (files or Unix PIPE) to the target
 * database.
 */
bool
stream_apply_setup(StreamSpecs *specs, StreamApplyContext *context)
{
	/* init our context */
	if (!stream_apply_init_context(context,
								   specs->sourceDB,
								   specs->replayDB,
								   &(specs->paths),
								   specs->connStrings,
								   specs->origin,
								   specs->endpos))
	{
		/* errors have already been logged */
		return false;
	}

	context->logSQL = specs->logSQL;

	/* wait until the sentinel enables the apply process */
	if (!stream_apply_wait_for_sentinel(specs, context))
	{
		/* errors have already been logged */
		return false;
	}

	if (!context->apply)
	{
		log_notice("Apply mode is still disabled, quitting now");
		return true;
	}

	/* propagate targetDB from specs to context */
	context->targetDB = specs->targetDB;

	/*
	 * Determine previousLSN (the apply cursor) before opening the CDC files
	 * so we can select the correct starting file when file rotation has
	 * produced multiple output.db files during prefetch.
	 */
	context->rawSpool = stream_uses_raw_spool(specs);

	if (context->rawSpool)
	{
		if (!stream_apply_spool_session(context))
		{
			log_error("Failed to set up the apply session for the raw spool");
			return false;
		}
	}
	else if (!setupReplicationOrigin(context))
	{
		log_error("Failed to setup replication origin on the target database");
		return false;
	}

	/*
	 * Keepalives are consumed with their own cursor, so that previousLSN only
	 * ever moves to a COMMIT the apply executed.  Start it at the origin, or a
	 * resumed run replays every keepalive the previous one already saw.
	 */
	context->keepaliveLSN = context->previousLSN;

	/* build the target relkind cache (matview detection) */
	if (!stream_apply_load_target_relkinds(context))
	{
		/* non-fatal: log warning and continue without matview interception */
		log_warn("Failed to load target relkind cache; "
				 "CDC against materialized views will fail if encountered");
	}

	/*
	 * Pre-populate specs->outputDB->dbfile with the correct starting file:
	 *
	 *  - previousLSN > 0: the origin already has progress; open the file
	 *    whose LSN range contains that LSN.
	 *  - previousLSN == 0: fresh start; open the oldest file (smallest id)
	 *    so we process every file in order when rotation has already happened.
	 *
	 * ld_store_open_outputdb skips its own set_current call when the
	 * filename is already set.
	 */
	if (!context->rawSpool)
	{
		if (context->previousLSN != InvalidXLogRecPtr)
		{
			if (!ld_store_set_cdc_filename_at_lsn(specs, context->previousLSN))
			{
				/* errors have already been logged */
				return false;
			}
		}
		else
		{
			if (!ld_store_set_first_cdc_filename(specs))
			{
				/* errors have already been logged */
				return false;
			}
		}

		if (!ld_store_open_outputdb(specs))
		{
			/* errors have already been logged */
			return false;
		}

		if (!ld_store_open_replaydb(specs))
		{
			/* errors have already been logged */
			return false;
		}
	}

	char *process =
		specs->mode == STREAM_MODE_CATCHUP ? "Catchup-up with" : "Replaying";

	if (context->endpos != InvalidXLogRecPtr)
	{
		if (stream_endpos_done_before(context->sourceDB, context->rawSpool,
									  context->endpos, context->previousLSN))
		{
			log_info("Current endpos %X/%X was previously reached at %X/%X",
					 LSN_FORMAT_ARGS(context->endpos),
					 LSN_FORMAT_ARGS(context->previousLSN));

			return true;
		}

		log_info("%s changes from LSN %X/%X up to endpos LSN %X/%X",
				 process,
				 LSN_FORMAT_ARGS(context->previousLSN),
				 LSN_FORMAT_ARGS(context->endpos));
	}
	else
	{
		log_info("%s changes from LSN %X/%X",
				 process,
				 LSN_FORMAT_ARGS(context->previousLSN));
	}

	return true;
}


/*
 * stream_apply_cleanup cleans up the resources used by the apply process.
 */
bool
stream_apply_cleanup(StreamApplyContext *context)
{
	/* make sure we close the connection on the way out */
	(void) pgsql_finish(&(context->controlPgConn));

	(void) pgsql_finish(&(context->applyPgConn));

	/* free the target relkind in-memory cache */
	TargetRelkind *entry, *tmp;

	HASH_ITER(hh, context->targetRelkindCache, entry, tmp)
	{
		HASH_DEL(context->targetRelkindCache, entry);
		free(entry);
	}

	/* free the prepared statements, and the texts that the raw path keeps */
	PreparedStmt *head, *headTmp;

	HASH_ITER(hh, context->preparedStmt, head, headTmp)
	{
		HASH_DEL(context->preparedStmt, head);

		for (PreparedStmt *stmt = head; stmt != NULL;)
		{
			PreparedStmt *gone = stmt;

			stmt = stmt->next;
			free(gone->sql);
			free(gone);
		}
	}

	return true;
}


/*
 * stream_apply_wait_for_sentinel fetches the current pgcopydb sentinel values:
 * the catchup processing only gets to start when the sentinel "apply" column
 * has been set to true.
 */
bool
stream_apply_wait_for_sentinel(StreamSpecs *specs, StreamApplyContext *context)
{
	bool firstLoop = true;
	CopyDBSentinel sentinel = { 0 };

	/* make sure context->apply is false before entering the loop */
	context->apply = false;

	while (!context->apply)
	{
		if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			log_info("Apply process received a shutdown signal "
					 "while waiting for apply mode, "
					 "quitting now");
			return true;
		}

		/* this reconnects on each loop iteration, every 10s by default */
		if (!sentinel_get(specs->sourceDB, &sentinel))
		{
			log_warn("Retrying to fetch pgcopydb sentinel values in %ds",
					 CATCHINGUP_SLEEP_MS / 10);
			pg_usleep(CATCHINGUP_SLEEP_MS * 1000);

			continue;
		}

		/*
		 * Now grab the current sentinel values.
		 *
		 * The pgcopydb sentinel table contains an endpos. The --endpos command
		 * line option (found in specs->endpos) prevails, but when it's not
		 * been used, we have a look at the sentinel value.
		 */
		context->startpos = sentinel.startpos;
		context->apply = sentinel.apply;

		if (specs->endpos == InvalidXLogRecPtr)
		{
			context->endpos = sentinel.endpos;
		}
		else if (context->endpos != sentinel.endpos)
		{
			log_warn("Sentinel endpos is %X/%X, overriden by --endpos %X/%X",
					 LSN_FORMAT_ARGS(sentinel.endpos),
					 LSN_FORMAT_ARGS(specs->endpos));
		}

		if (context->previousLSN == InvalidXLogRecPtr)
		{
			context->previousLSN = sentinel.replay_lsn;
		}
		else
		{
			log_debug("stream_apply_wait_for_sentinel: "
					  "previous lsn %X/%X, replay_lsn %X/%X",
					  LSN_FORMAT_ARGS(context->previousLSN),
					  LSN_FORMAT_ARGS(sentinel.replay_lsn));
		}

		log_debug("startpos %X/%X endpos %X/%X apply %s",
				  LSN_FORMAT_ARGS(context->startpos),
				  LSN_FORMAT_ARGS(context->endpos),
				  context->apply ? "enabled" : "disabled");

		if (context->apply)
		{
			break;
		}

		if (firstLoop)
		{
			firstLoop = false;

			log_info("Waiting until the pgcopydb sentinel apply is enabled");
		}

		/* avoid buzy looping and avoid hammering the source database */
		pg_usleep(CATCHINGUP_SLEEP_MS * 1000);
	}

	/* when apply was already set on first loop, don't even mention it */
	if (!firstLoop)
	{
		log_info("The pgcopydb sentinel has enabled applying changes");
	}

	return true;
}


/*
 * stream_apply_store_lsn publishes the position the apply committed. On the
 * raw path that position is W, which segment cleanup reads, so there the write
 * takes the guarded writer, which refuses a value below the stored one.
 */
static bool
stream_apply_store_lsn(StreamApplyContext *context, uint64_t lsn,
					   CopyDBSentinel *sentinel)
{
	return sentinel_sync_apply(context->sourceDB, lsn, context->rawSpool,
							   sentinel);
}


/*
 * stream_apply_sync_sentinel sync with the pgcopydb sentinel table, sending
 * the current replay LSN position and fetching the maybe new endpos and apply
 * values.
 */
bool
stream_apply_sync_sentinel(StreamApplyContext *context, bool findDurableLSN)
{
	uint64_t durableLSN = InvalidXLogRecPtr;

	/*
	 * At endpos, publish the last LSN the apply actually committed. It is not
	 * necessarily endpos: endpos can fall between or inside transactions, and
	 * replay_lsn has to stay a measurement of applied work.
	 */
	if (context->reachedEndPos || !findDurableLSN)
	{
		durableLSN = context->previousLSN;
	}
	else
	{
		if (!stream_apply_find_durable_lsn(context, &durableLSN))
		{
			log_warn("Skipping sentinel replay_lsn update: "
					 "failed to find a durable LSN matching current flushLSN");
			return true;
		}
	}

	/*
	 * Each replay_lsn write is a source.db fsync, so write a new value at most
	 * once a second, and at once where a caller waits on it. Always read, so
	 * a new endpos or apply value is seen before the next transaction.
	 */
	uint64_t now = time(NULL);
	bool force = context->reachedEndPos || findDurableLSN ||
				 (context->endpos != InvalidXLogRecPtr &&
				  context->endpos <= durableLSN);
	bool write = durableLSN != context->sentinelWrittenLSN &&
				 (force || 1 <= now - context->sentinelSyncTime);

	CopyDBSentinel sentinel = { 0 };

	bool synced = write ?
				  stream_apply_store_lsn(context, durableLSN, &sentinel) :
				  sentinel_get(context->sourceDB, &sentinel);

	if (!synced)
	{
		log_warn("Failed to sync progress with the pgcopydb sentinel");
		return true;
	}

	if (write)
	{
		context->sentinelWrittenLSN = durableLSN;
		context->sentinelSyncTime = now;
	}

	context->apply = sentinel.apply;
	context->endpos = sentinel.endpos;
	context->startpos = sentinel.startpos;

	log_debug("stream_apply_sync_sentinel: "
			  "write_lsn %X/%X flush_lsn %X/%X replay_lsn %X/%X "
			  "startpos %X/%X endpos %X/%X apply %s",
			  LSN_FORMAT_ARGS(sentinel.write_lsn),
			  LSN_FORMAT_ARGS(sentinel.flush_lsn),
			  LSN_FORMAT_ARGS(sentinel.replay_lsn),
			  LSN_FORMAT_ARGS(context->startpos),
			  LSN_FORMAT_ARGS(context->endpos),
			  context->apply ? "enabled" : "disabled");

	return true;
}


/*
 * stream_apply_sql connects to the target database system and applies the
 * given SQL command as prepared by the stream_transform_file or
 * stream_transform_stream function.
 */
bool
stream_apply_sql(StreamApplyContext *context,
				 LogicalMessageMetadata *metadata,
				 const char *sql)
{
	PGSQL *applyPgConn = &(context->applyPgConn);

	switch (metadata->action)
	{
		case STREAM_ACTION_SWITCH:
		{
			log_debug("SWITCH from %X/%X to %X/%X",
					  LSN_FORMAT_ARGS(context->switchLSN),
					  LSN_FORMAT_ARGS(metadata->lsn));

			/*
			 * Track the SWITCH LSN, it helps to determine the next
			 * .sql file to apply.
			 */
			context->switchLSN = metadata->lsn;

			/*
			 * Advance previousLSN and sync sentinel.replay_lsn to the SWITCH
			 * position.  Without this, follow_reached_endpos() compares
			 * sentinel.replay_lsn (last COMMIT) against sentinel.endpos and
			 * finds them unequal, causing follow_main_loop() to restart the
			 * CATCHUP→REPLAY cycle forever even though all WAL has been applied.
			 *
			 * A SWITCH message marks a WAL-segment boundary and is always the
			 * last record in a replayDB segment; its LSN is the endpos that the
			 * inject/sentinel process sets.  Syncing here allows
			 * follow_reached_endpos() to detect completion correctly.
			 */
			context->previousLSN = metadata->lsn;

			bool findDurableLSN =
				context->reachedEOF ||
				(context->endpos != InvalidXLogRecPtr &&
				 context->endpos <= metadata->lsn);

			if (!stream_apply_sync_sentinel(context, findDurableLSN))
			{
				log_warn("Failed to sync sentinel at SWITCH LSN %X/%X, "
						 "will retry on next iteration",
						 LSN_FORMAT_ARGS(metadata->lsn));
			}

			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= metadata->lsn)
			{
				context->reachedEndPos = true;

				log_notice("Apply reached end position %X/%X at SWITCH %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(metadata->lsn));
			}

			break;
		}

		case STREAM_ACTION_BEGIN:
		{
			if (metadata->lsn == InvalidXLogRecPtr ||
				IS_EMPTY_STRING_BUFFER(metadata->timestamp))
			{
				log_fatal("Failed to parse BEGIN message: %s", sql);
				return false;
			}

			bool txnCommitLSNFound = false;

			if (!readTxnCommitLSN(metadata,
								  context->paths.dir,
								  &txnCommitLSNFound))
			{
				log_error("Failed to read transaction metadata file");
				return false;
			}

			/*
			 * Few a time, BEGIN won't have a txnCommitLSN for the txn which
			 * spread across multiple WAL segments. We call that txn as
			 * a continuedTxn and allow it to be replayed until we encounter
			 * a COMMIT message.
			 *
			 * The lsn of a COMMIT message determines whether to keep txn or
			 * abort.
			 */
			context->continuedTxn = !txnCommitLSNFound;

			/* did we reach the starting LSN positions now? */
			if (!context->reachedStartPos)
			{
				/*
				 * compare previousLSN with COMMIT LSN to safely include
				 * complete transactions while skipping already applied
				 * changes.
				 *
				 * this is particularly useful at the beginnig where
				 * BEGIN LSN of some transactions could be less than
				 * `consistent_point`, but COMMIT LSN of those transactions
				 * is guaranteed to be greater.
				 *
				 * in case of interruption and this is the first
				 * transaction to be applied, previousLSN should be equal
				 * to the last transaction's COMMIT LSN or the LSN of
				 * non-transaction action. Therefore, this condition will
				 * still hold true.
				 */
				context->reachedStartPos =
					context->previousLSN < metadata->txnCommitLSN;
			}

			bool skip = !context->reachedStartPos && !context->continuedTxn;

			log_debug("BEGIN %lld LSN %X/%X @%s, previous LSN %X/%X, COMMIT LSN %X/%X %s",
					  (long long) metadata->xid,
					  LSN_FORMAT_ARGS(metadata->lsn),
					  metadata->timestamp,
					  LSN_FORMAT_ARGS(context->previousLSN),
					  LSN_FORMAT_ARGS(metadata->txnCommitLSN),
					  skip ? "[skipping]" : "");

			/*
			 * Check if we reached the endpos LSN already.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= metadata->lsn)
			{
				context->reachedEndPos = true;

				log_notice("Apply reached end position %X/%X at BEGIN %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(metadata->lsn));

				return true;
			}

			/* actually skip this one if we didn't reach start pos yet */
			if (skip)
			{
				return true;
			}

			/*
			 * We're all good to replay that transaction, let's BEGIN and
			 * register our origin tracking on the target database.
			 */
			if (!pgsql_begin(applyPgConn))
			{
				/* errors have already been logged */
				return false;
			}

			/*
			 * If this transaction is going to reach the endpos, then we're
			 * happy to wait until it's been sync'ed on-disk by Postgres on the
			 * target.
			 *
			 * In other words, use synchronous_commit = on.
			 */
			bool commitLSNreachesEndPos =
				context->endpos != InvalidXLogRecPtr &&
				!context->continuedTxn &&
				context->endpos <= metadata->txnCommitLSN;

			GUC *settings =
				commitLSNreachesEndPos || context->reachedEOF
				? applySettingsSync
				: applySettings;

			if (commitLSNreachesEndPos)
			{
				log_notice("BEGIN transaction with COMMIT LSN %X/%X which is "
						   "reaching endpos %X/%X, synchronous_commit is on",
						   LSN_FORMAT_ARGS(metadata->txnCommitLSN),
						   LSN_FORMAT_ARGS(context->endpos));
			}

			if (!pgsql_set_gucs(applyPgConn, settings))
			{
				log_error("Failed to set the apply GUC settings, "
						  "see above for details");
				return false;
			}

			context->transactionInProgress = true;

			break;
		}

		case STREAM_ACTION_ROLLBACK:
		{
			/* Rollback the transaction */
			if (!pgsql_execute(applyPgConn, "ROLLBACK"))
			{
				/* errors have already been logged */
				return false;
			}

			/* Reset the transactionInProgress after abort */
			context->transactionInProgress = false;

			/* Reevaluate reachedStartPos after rollback */
			context->reachedStartPos = false;

			break;
		}

		case STREAM_ACTION_COMMIT:
		{
			context->reachedStartPos = context->previousLSN < metadata->lsn;

			if (context->continuedTxn)
			{
				/*
				 * Write the transaction metadata file for continuedTxn.
				 * This file will be used for the resumed transaction
				 * to determine whether allow the transaction to be
				 * replayed or not.
				 * Without this, executing the same continuedTxn twice
				 * will result in duplicate key errors if the table has
				 * unique constraints.
				 */
				if (!writeTxnCommitMetadata(metadata, context->paths.dir))
				{
					log_error("Failed to write transaction metadata file, "
							  "see above for details");
					return false;
				}
			}

			if (!context->reachedStartPos)
			{
				/*
				 * Abort if we are not yet reachedStartPos and txn is a
				 * continuedTxn.
				 */
				if (context->continuedTxn)
				{
					log_notice("Skip(abort) applied transaction %lld LSN %X/%X "
							   "@%s, previous LSN %X/%X",
							   (long long) metadata->xid,
							   LSN_FORMAT_ARGS(metadata->lsn),
							   metadata->timestamp,
							   LSN_FORMAT_ARGS(context->previousLSN));

					/* Rollback the transaction */
					if (!pgsql_execute(applyPgConn, "ROLLBACK"))
					{
						/* errors have already been logged */
						return false;
					}

					/* Reset the transactionInProgress after abort */
					context->transactionInProgress = false;
					context->continuedTxn = false;
				}

				return true;
			}

			log_trace("COMMIT %lld LSN %X/%X",
					  (long long) metadata->xid,
					  LSN_FORMAT_ARGS(metadata->lsn));

			/* the origin moves to the transaction COMMIT LSN */
			if (!stream_apply_commit(context, metadata->lsn, metadata->timestamp))
			{
				log_error("Failed to commit apply transaction, "
						  "see above for details");
				return false;
			}

			context->transactionInProgress = false;
			context->previousLSN = metadata->lsn;

			/*
			 * At COMMIT time we might have reached the endpos: we know
			 * that already when endpos <= lsn. It's important to check
			 * that at COMMIT record time, because that record might be the
			 * last entry of the file we're applying.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= context->previousLSN)
			{
				context->reachedEndPos = true;

				log_notice("Apply reached end position %X/%X at COMMIT %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(context->previousLSN));
				return true;
			}

			break;
		}

		case STREAM_ACTION_ENDPOS:
		{
			if (!context->reachedStartPos && !context->continuedTxn)
			{
				return true;
			}

			log_debug("ENDPOS %X/%X found at %X/%X",
					  LSN_FORMAT_ARGS(metadata->lsn),
					  LSN_FORMAT_ARGS(context->previousLSN));

			/*
			 * It could be the current endpos, or the endpos of a previous
			 * run.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= metadata->lsn)
			{
				context->previousLSN = metadata->lsn;
				context->reachedEndPos = true;

				log_notice("Apply reached end position %X/%X at ENDPOS %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(context->previousLSN));

				if (context->transactionInProgress)
				{
					if (!pgsql_execute(applyPgConn, "ROLLBACK"))
					{
						/* errors have already been logged */
						return false;
					}

					context->transactionInProgress = false;
				}

				return true;
			}

			break;
		}

		/*
		 * A KEEPALIVE message is replayed as its own transaction where the
		 * only thgin we do is call into the replication origin tracking
		 * API to advance our position on the target database.
		 */
		case STREAM_ACTION_KEEPALIVE:
		{
			/* did we reach the starting LSN positions now? */
			if (!context->reachedStartPos && !context->continuedTxn)
			{
				context->reachedStartPos =
					context->previousLSN < metadata->lsn;
			}

			/* in a transaction only the COMMIT LSN is tracked */
			if (context->transactionInProgress)
			{
				return true;
			}

			log_trace("KEEPALIVE LSN %X/%X @%s, previous LSN %X/%X %s",
					  LSN_FORMAT_ARGS(metadata->lsn),
					  metadata->timestamp,
					  LSN_FORMAT_ARGS(context->previousLSN),
					  context->reachedStartPos ? "" : "[skipping]");

			if (metadata->lsn == InvalidXLogRecPtr)
			{
				log_fatal("Failed to parse KEEPALIVE message: %s", sql);
				return false;
			}

			/*
			 * When the timestamp is empty (e.g. from a stale SQL file
			 * written before the empty-timestamp fix), use the current
			 * time as a fallback. The timestamp is only used for
			 * replication origin tracking, so a local timestamp is safe.
			 */
			if (IS_EMPTY_STRING_BUFFER(metadata->timestamp))
			{
				TimestampTz now = feGetCurrentTimestamp();

				if (!pgsql_timestamptz_to_string(now,
												 metadata->timestamp,
												 sizeof(metadata->timestamp)))
				{
					log_fatal("Failed to generate fallback timestamp "
							  "for KEEPALIVE message: %s", sql);
					return false;
				}

				log_debug("KEEPALIVE at LSN %X/%X has empty timestamp, "
						  "using current time \"%s\" as fallback",
						  LSN_FORMAT_ARGS(metadata->lsn),
						  metadata->timestamp);
			}

			/*
			 * Check if we reached the endpos LSN already. If the keepalive
			 * message is the endpos, still apply it: its only purpose is
			 * to maintain our replication origin tracking on the target
			 * database.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos < metadata->lsn)
			{
				/*
				 * previousLSN is the apply filter, the transform cursor and
				 * the restart seed at once, and it only ever moves forward.
				 * Moving it to a keepalive at or past endpos hides every
				 * transaction that commits below that position from this run
				 * and from any later one, which is how committed rows go
				 * missing at cutover.  Record the sighting separately and
				 * leave the cursor on the last commit we applied.
				 */
				context->reachedEndPos = true;
				context->endPosRecordSeen = true;

				log_notice("Apply reached end position %X/%X at KEEPALIVE %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(metadata->lsn));

				return true;
			}

			/* actually skip this one if we didn't reach start pos yet */
			if (!context->reachedStartPos)
			{
				return true;
			}

			/* skip KEEPALIVE message that won't make progress */
			if (metadata->lsn == context->previousLSN)
			{
				return true;
			}

			if (!pgsql_begin(applyPgConn))
			{
				/* errors have already been logged */
				return false;
			}

			/*
			 * Replication origin is handled differently by the postgres
			 * backend to avoid database bloat and runtime overhead[1].
			 * This optimization leads to persist origin progress only when
			 * the txn modifies the state of the database. So, an empty txn
			 * created to update KEEPALIVE LSN effectively ignored by the
			 * backend leading to not updating the origin progress.
			 *
			 * To workaround this, we execute `SELECT txid_current()` query to
			 * force the backend to update the origin progress.
			 *
			 * [1] https://www.postgresql.org/docs/current/replication-origins.html
			 */
			char *sql = "SELECT txid_current()";

			if (!pgsql_execute(applyPgConn, sql))
			{
				/* errors have already been logged */
				return false;
			}

			/*
			 * Use context->previousLSN (the last committed data-transaction
			 * LSN) rather than metadata->lsn (the KEEPALIVE position) for the
			 * replication origin advancement.
			 *
			 * A KEEPALIVE fires at cur_record_lsn which may be *inside* an
			 * uncommitted transaction (the mid-transaction endpos scenario).
			 * If we advance the origin to that position, the next apply
			 * session starts its replay cursor at the KEEPALIVE lsn, which
			 * skips the straddling transaction's BEGIN and DML rows (their
			 * lsn < KEEPALIVE lsn).
			 *
			 * By recording only the last durably committed transaction's LSN,
			 * the replay cursor on the next session will start from
			 * previousLSN and naturally include any straddling transaction.
			 *
			 * Fall back to metadata->lsn when previousLSN is zero (origin
			 * has never been advanced in this session).
			 */
			uint64_t originLSN =
				(context->previousLSN != InvalidXLogRecPtr)
				? context->previousLSN
				: metadata->lsn;

			char lsn[PG_LSN_MAXLENGTH] = { 0 };

			sformat(lsn, sizeof(lsn), "%X/%X",
					LSN_FORMAT_ARGS(originLSN));

			/*
			 * An abort after this setup moves the origin no further than the
			 * COMMIT would, so the pipelined form is safe and stays cheap.
			 */
			if (!pgsql_replication_origin_xact_setup(applyPgConn,
													 lsn,
													 metadata->timestamp))
			{
				/* errors have already been logged */
				return false;
			}

			/* calling pgsql_commit() would finish the connection, avoid */
			if (!pgsql_execute(applyPgConn, "COMMIT"))
			{
				/* errors have already been logged */
				return false;
			}

			/* only a COMMIT moves previousLSN: see the endpos check above */

			/*
			 * At COMMIT time we might have reached the endpos: we know
			 * that already when endpos <= lsn. It's important to check
			 * that at COMMIT record time, because that record might be the
			 * last entry of the file we're applying.
			 */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= metadata->lsn)
			{
				context->reachedEndPos = true;
				context->endPosRecordSeen = true;

				log_notice("Apply reached end position %X/%X at KEEPALIVE %X/%X",
						   LSN_FORMAT_ARGS(context->endpos),
						   LSN_FORMAT_ARGS(metadata->lsn));
				break;
			}

			break;
		}

		case STREAM_ACTION_INSERT:
		case STREAM_ACTION_UPDATE:
		case STREAM_ACTION_DELETE:
		{
			/*
			 * We still allow continuedTxn, COMMIT message determines whether
			 * to keep the transaction or abort it.
			 */
			if (!context->reachedStartPos && !context->continuedTxn)
			{
				return true;
			}

			uint32_t hash = metadata->hash;
			PreparedStmt *stmtHashTable = context->preparedStmt;
			PreparedStmt *stmt = NULL;

			HASH_FIND(hh, stmtHashTable, &hash, sizeof(hash), stmt);

			if (stmt == NULL)
			{
				char name[NAMEDATALEN] = { 0 };
				sformat(name, sizeof(name), "%x", metadata->hash);

				if (!stream_apply_prepare(context, name, metadata->stmt))
				{
					/* errors have already been logged */
					return false;
				}

				stmt = (PreparedStmt *) calloc(1, sizeof(PreparedStmt));
				stmt->hash = hash;
				stmt->prepared = true;

				HASH_ADD(hh, stmtHashTable, hash, sizeof(hash), stmt);

				/* HASH_ADD can change the pointer in place, update */
				context->preparedStmt = stmtHashTable;
			}

			/*
			 * In the SQLite pipeline the replay row carries the parameter
			 * array in the same row (passed here via metadata->jsonBuffer).
			 * Execute the statement immediately after preparing it.
			 */
			if (metadata->jsonBuffer != NULL)
			{
				char name[NAMEDATALEN] = { 0 };
				sformat(name, sizeof(name), "%x", metadata->hash);

				JSON_Value *js = json_parse_string(metadata->jsonBuffer);

				if (json_value_get_type(js) != JSONArray)
				{
					log_error("Failed to parse DML args array: %s",
							  metadata->jsonBuffer);
					return false;
				}

				JSON_Array *jsArray = json_value_get_array(js);
				int count = json_array_get_count(jsArray);

				/* an all-NULL old row has no parameters, it must still run */
				const char **paramValues = NULL;

				if (0 < count)
				{
					paramValues = (const char **) calloc(count, sizeof(char *));

					if (paramValues == NULL)
					{
						log_error(ALLOCATION_FAILED_ERROR);
						return false;
					}

					for (int i = 0; i < count; i++)
					{
						paramValues[i] = json_array_get_string(jsArray, i);
					}
				}

				if (!pgsql_execute_prepared(applyPgConn, name,
											count, paramValues,
											NULL, NULL))
				{
					/* errors have already been logged */
					return false;
				}

				free(paramValues);
				json_value_free(js);
			}

			break;
		}

		case STREAM_ACTION_EXECUTE:
		{
			/*
			 * We still allow continuedTxn, COMMIT message determines whether
			 * to keep the transaction or abort it.
			 */
			if (!context->reachedStartPos && !context->continuedTxn)
			{
				return true;
			}

			uint32_t hash = metadata->hash;
			PreparedStmt *stmtHashTable = context->preparedStmt;
			PreparedStmt *stmt = NULL;

			HASH_FIND(hh, stmtHashTable, &hash, sizeof(hash), stmt);

			if (stmt == NULL)
			{
				log_warn("BUG: Failed to find statement %x in stmtHashTable",
						 hash);
			}

			char name[NAMEDATALEN] = { 0 };
			sformat(name, sizeof(name), "%x", metadata->hash);

			JSON_Value *js = json_parse_string(metadata->jsonBuffer);

			if (json_value_get_type(js) != JSONArray)
			{
				log_error("Failed to parse EXECUTE array: %s",
						  metadata->jsonBuffer);
				return false;
			}

			JSON_Array *jsArray = json_value_get_array(js);

			int count = json_array_get_count(jsArray);

			/* an all-NULL old row has no parameters, it must still run */
			const char **paramValues = NULL;

			if (0 < count)
			{
				paramValues = (const char **) calloc(count, sizeof(char *));

				if (paramValues == NULL)
				{
					log_error(ALLOCATION_FAILED_ERROR);
					return false;
				}

				for (int i = 0; i < count; i++)
				{
					const char *value = json_array_get_string(jsArray, i);
					paramValues[i] = value;
				}
			}

			if (!pgsql_execute_prepared(applyPgConn, name,
										count, paramValues,
										NULL, NULL))
			{
				/* errors have already been logged */
				return false;
			}


			break;
		}

		case STREAM_ACTION_TRUNCATE:
		{
			/*
			 * We still allow continuedTxn, COMMIT message determines whether
			 * to keep the transaction or abort it.
			 */
			if (!context->reachedStartPos && !context->continuedTxn)
			{
				return true;
			}

			if (!stream_apply_truncate(context, sql))
			{
				/* errors have already been logged */
				return false;
			}
			break;
		}

		default:
		{
			log_error("Failed to parse action %c for SQL query: %s",
					  metadata->action,
					  sql);

			return false;
		}
	}

	return true;
}


/*
 * TargetRelkindContext is the callback context for the pg_class query that
 * loads matviews ('m') and partitioned tables ('p') from the target database.
 */
typedef struct TargetRelkindContext
{
	char sqlstate[6];

	StreamApplyContext *applyContext;
	bool parsedOk;
} TargetRelkindContext;


/*
 * parseTargetRelkinds is the pgsql_execute_with_params callback that processes
 * each row from the pg_class query: upserts into the target SQLite s_rel
 * catalog and adds to the in-memory TargetRelkind hash.
 */
static void
parseTargetRelkinds(void *ctx, PGresult *result)
{
	TargetRelkindContext *context = (TargetRelkindContext *) ctx;
	StreamApplyContext *applyContext = context->applyContext;

	int nTuples = PQntuples(result);

	for (int i = 0; i < nTuples; i++)
	{
		char *nspname = PQgetvalue(result, i, 0);
		char *relname = PQgetvalue(result, i, 1);
		char *relkindStr = PQgetvalue(result, i, 2);
		char *ispopstr = PQgetvalue(result, i, 3);
		char relkind = relkindStr[0];
		bool ispopulated = (ispopstr != NULL && ispopstr[0] == 't');

		/* populate SQLite target catalog when available */
		if (applyContext->targetDB != NULL &&
			applyContext->targetDB->db != NULL)
		{
			if (!catalog_upsert_target_s_rel(applyContext->targetDB,
											 nspname, relname,
											 relkind, ispopulated))
			{
				log_warn("Failed to cache target relation \"%s\".\"%s\" "
						 "(relkind '%c') in SQLite",
						 nspname, relname, relkind);
			}
		}

		/* always populate the in-memory hash */
		TargetRelkind *entry =
			(TargetRelkind *) calloc(1, sizeof(TargetRelkind));

		if (entry == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			context->parsedOk = false;
			return;
		}

		strlcpy(entry->nspname, nspname, sizeof(entry->nspname));
		strlcpy(entry->relname, relname, sizeof(entry->relname));
		entry->relkind = relkind;

		unsigned keylen =
			offsetof(TargetRelkind, relname) +
			sizeof(entry->relname) -
			offsetof(TargetRelkind, nspname);

		HASH_ADD(hh, applyContext->targetRelkindCache, nspname, keylen, entry);
	}

	context->parsedOk = true;
}


/*
 * stream_apply_load_target_relkinds queries the target database for all
 * matviews ('m') and partitioned tables ('p'), persists them into the target
 * SQLite catalog's s_rel table, and builds the in-memory TargetRelkind hash
 * used during DML apply for REFRESH interception and TRUNCATE rewriting.
 */
static bool
stream_apply_load_target_relkinds(StreamApplyContext *context)
{
	/* open/init the target SQLite catalog when provided */
	if (context->targetDB != NULL && context->targetDB->db == NULL)
	{
		if (!catalog_init(context->targetDB))
		{
			log_warn("Failed to open target schema catalog; "
					 "relkind cache will be in-memory only");
		}
	}

	char *sql =
		"  select n.nspname, c.relname, c.relkind, c.relispopulated "
		"    from pg_class c "
		"    join pg_namespace n on n.oid = c.relnamespace "
		"   where c.relkind in ('m', 'p') "
		"     and n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')"
		"   order by n.nspname, c.relname";

	TargetRelkindContext relkindContext = {
		.applyContext = context,
		.parsedOk = false,
	};

	if (!pgsql_execute_with_params(&(context->controlPgConn), sql,
								   0, NULL, NULL,
								   &relkindContext, &parseTargetRelkinds))
	{
		log_error("Failed to query target database for relkind metadata");
		return false;
	}

	if (!relkindContext.parsedOk)
	{
		log_error("Failed to cache target relkind metadata");
		return false;
	}

	int count = HASH_COUNT(context->targetRelkindCache);

	if (count > 0)
	{
		log_info("Loaded %d target relation(s) into relkind cache "
				 "(matviews and partitioned tables)",
				 count);
	}
	else
	{
		log_debug("No matviews or partitioned tables found on target; "
				  "REFRESH interception and TRUNCATE rewriting are inactive");
	}

	return true;
}


/*
 * setupConnection sets up a connection to the target database.
 */
static bool
setupConnection(PGSQL *pgsql, StreamApplyContext *context)
{
	if (!pgsql_init(pgsql,
					context->connStrings->target_pguri,
					PGSQL_CONN_TARGET))
	{
		/* errors have already been logged */
		return false;
	}

	/* we're going to send several replication origin commands */
	pgsql->connectionStatementType = PGSQL_CONNECTION_MULTI_STATEMENT;

	/* we also might want to skip logging any SQL query that we apply */
	pgsql->logSQL = context->logSQL;

	/*
	 * Grab the Postgres server version on the target, we need to know that for
	 * being able to call pgsql_current_wal_insert_lsn using the right Postgres
	 * function name.
	 */
	if (!pgsql_server_version(pgsql))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * setupReplicationOrigin ensures that a replication origin has been created on
 * the target database, and if it has been created previously then fetches the
 * previous LSN position it was at.
 *
 * Also setupReplicationOrigin calls pg_replication_origin_setup() in the
 * current connection.
 */
bool
setupReplicationOrigin(StreamApplyContext *context)
{
	char *nodeName = context->origin;

	/*
	 * A dedicated connection to apply logical messages into the target.
	 * This will be converted to pipeline mode after we have setup the
	 * replication origin.
	 */
	PGSQL *applyPgConn = &(context->applyPgConn);
	if (!setupConnection(applyPgConn, context))
	{
		/* errors have already been logged */
		return false;
	}

	if (applyPgConn->pgversion_num >= 170000 &&
		!pgsql_set_gucs(applyPgConn, applySessionSettings17))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Establish a regular connection for operations requiring immediate
	 * responses, such as finding the WAL insert LSN.
	 */
	if (!setupConnection(&context->controlPgConn, context))
	{
		log_error("Failed to setup pipeline mode on target connection");
		return false;
	}

	uint32_t oid = 0;

	if (!pgsql_replication_origin_oid(applyPgConn, nodeName, &oid))
	{
		/* errors have already been logged */
		return false;
	}

	log_debug("setupReplicationOrigin: oid == %u", oid);

	if (oid == 0)
	{
		log_error("Failed to fetch progress for replication origin \"%s\": "
				  "replication origin not found on target database",
				  nodeName);
		(void) pgsql_finish(applyPgConn);
		(void) pgsql_finish(&context->controlPgConn);
		return false;
	}

	/*
	 * Fetch the replication origin LSN tracking, which is maintained in a
	 * transactional fashion with the SQL that's been replayed. It's the
	 * authoritative value for progress at reconnect, given that we use
	 * synchronous_commit off.
	 */
	uint64_t originLSN = InvalidXLogRecPtr;

	if (!pgsql_replication_origin_progress(applyPgConn, nodeName, true, &originLSN))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * The context->previousLSN may have been initialized already from the
	 * sentinel, when restarting a follow operation. For more details see
	 * function stream_apply_wait_for_sentinel().
	 */
	if (context->previousLSN == InvalidXLogRecPtr)
	{
		log_info("Setting up previous LSN from "
				 "replication origin \"%s\" progress at %X/%X",
				 nodeName,
				 LSN_FORMAT_ARGS(originLSN));

		context->previousLSN = originLSN;
	}
	else if (context->previousLSN != originLSN)
	{
		log_info("Setting up previous LSN from "
				 "replication origin \"%s\" progress at %X/%X, "
				 "overriding previous value %X/%X",
				 nodeName,
				 LSN_FORMAT_ARGS(originLSN),
				 LSN_FORMAT_ARGS(context->previousLSN));

		context->previousLSN = originLSN;
	}

	log_debug("setupReplicationOrigin: replication origin \"%s\" "
			  "found at %X/%X",
			  nodeName,
			  LSN_FORMAT_ARGS(context->previousLSN));

	if (!pgsql_replication_origin_session_setup(applyPgConn, nodeName))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Enter into pipeline mode, SQL statements which expects sync responses
	 * are not allowed in this connection anymore.
	 */
	if (!pgsql_enable_pipeline_mode(applyPgConn))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * How many 100 ms passes a spool worker waits for the backend of the previous
 * run to let go of its replication origin.
 *
 * The number is that of APPLY_SLOT_RELEASE_WAIT, which bounds the release of a
 * source slot in the N-slot finish. The loop here is its own, because the
 * single-slot code reuses nothing of that finish.
 */
#define APPLY_ORIGIN_ACQUIRE_WAIT 300

/* SQLSTATE object_in_use: another session still holds the origin */
#define APPLY_ORIGIN_IN_USE "55006"


/*
 * stream_apply_spool_connect prepares the target for a worker that applies
 * from the raw spool: the two connections, every session setting a group
 * needs, the replication origin, and the position the target committed.
 *
 * The order carries the exactly-once rules of the design. A successful origin
 * acquire proves that the backend of the previous run is gone and that its
 * last commit is settled, so the flushed origin is read after it.
 */
static bool
stream_apply_spool_connect(StreamApplyContext *context)
{
	PGSQL *applyPgConn = &(context->applyPgConn);
	uint32_t oid = 0;

	/* the control connection answers what the pipeline cannot: a relkind */
	if (!setupConnection(applyPgConn, context) ||
		!setupConnection(&(context->controlPgConn), context))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_set_gucs(applyPgConn, applySpoolSettings))
	{
		/* errors have already been logged */
		return false;
	}

	if (applyPgConn->pgversion_num >= 140000 &&
		!pgsql_set_gucs(applyPgConn, applySessionSettings14))
	{
		/* errors have already been logged */
		return false;
	}

	if (applyPgConn->pgversion_num >= 170000 &&
		!pgsql_set_gucs(applyPgConn, applySessionSettings17))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_replication_origin_oid(applyPgConn, context->origin, &oid))
	{
		/* errors have already been logged */
		return false;
	}

	if (oid == 0)
	{
		log_error("Failed to fetch progress for replication origin \"%s\": "
				  "replication origin not found on target database",
				  context->origin);
		return false;
	}

	for (int attempt = 1;; attempt++)
	{
		applyPgConn->sqlstate[0] = '\0';

		if (pgsql_replication_origin_session_setup(applyPgConn, context->origin))
		{
			break;
		}

		if (!streq(applyPgConn->sqlstate, APPLY_ORIGIN_IN_USE) ||
			attempt >= APPLY_ORIGIN_ACQUIRE_WAIT ||
			stream_apply_stopping())
		{
			log_error("Failed to take replication origin \"%s\" "
					  "on the target database", context->origin);
			return false;
		}

		if (attempt == 1)
		{
			log_info("Waiting for the session that still holds replication "
					 "origin \"%s\" to exit", context->origin);
		}

		pg_usleep(100 * 1000);
	}

	return pgsql_replication_origin_progress(applyPgConn, context->origin, true,
											 &context->previousLSN);
}


/* Only the one-worker path reads and writes the sentinel during setup. */
static bool
stream_apply_spool_session(StreamApplyContext *context)
{
	CopyDBSentinel sentinel = { 0 };
	if (!stream_apply_spool_connect(context))
	{
		/* errors have already been logged */
		return false;
	}
	uint64_t originLSN = context->previousLSN;

	if (!sentinel_get(context->sourceDB, &sentinel))
	{
		log_error("Failed to read the stored replay position of the spool");
		return false;
	}

	if (originLSN < sentinel.replay_lsn)
	{
		log_error("Replication origin \"%s\" is at %X/%X on the target, "
				  "below the stored replay position %X/%X: the target lost "
				  "commits that this work directory no longer holds",
				  context->origin,
				  LSN_FORMAT_ARGS(originLSN),
				  LSN_FORMAT_ARGS(sentinel.replay_lsn));
		return false;
	}

	/* segment cleanup reads the stored position, so a failed write ends here */
	if (!stream_apply_store_lsn(context, originLSN, &sentinel))
	{
		log_error("Failed to store the replay position %X/%X of this run",
				  LSN_FORMAT_ARGS(originLSN));
		return false;
	}

	context->sentinelWrittenLSN = originLSN;
	context->sentinelSyncTime = (uint64_t) time(NULL);

	log_info("Applying from the raw spool as replication origin \"%s\", "
			 "which the target committed up to %X/%X",
			 context->origin, LSN_FORMAT_ARGS(originLSN));

	/*
	 * Enter into pipeline mode, SQL statements which expects sync responses
	 * are not allowed in this connection anymore.
	 */
	return pgsql_enable_pipeline_mode(&context->applyPgConn);
}


/*
 * stream_apply_init_context initializes our context from pieces.
 */
bool
stream_apply_init_context(StreamApplyContext *context,
						  DatabaseCatalog *sourceDB,
						  DatabaseCatalog *replayDB,
						  CDCPaths *paths,
						  ConnStrings *connStrings,
						  char *origin,
						  uint64_t endpos)
{
	context->sourceDB = sourceDB;
	context->paths = *paths;

	/*
	 * We have to consider both the --endpos command line option and the
	 * pgcopydb sentinel endpos value. Typically the sentinel is updated after
	 * the fact, but we still give precedence to --endpos.
	 *
	 * The endpos parameter here comes from the --endpos command line option,
	 * the context->endpos might have been set by calling
	 * stream_apply_wait_for_sentinel() earlier (when in STREAM_MODE_PREFETCH).
	 */
	if (endpos != InvalidXLogRecPtr)
	{
		if (context->endpos != InvalidXLogRecPtr && context->endpos != endpos)
		{
			log_warn("Option --endpos %X/%X is used, "
					 "even when the pgcopydb sentinel endpos was set to %X/%X",
					 LSN_FORMAT_ARGS(endpos),
					 LSN_FORMAT_ARGS(context->endpos));
		}
		context->endpos = endpos;
	}

	context->reachedStartPos = false;
	context->continuedTxn = false;
	context->reachedEOF = false;

	context->connStrings = connStrings;

	strlcpy(context->origin, origin, sizeof(context->origin));

	return true;
}


/*
 * parseSQLAction returns the action that is implemented in the given SQL
 * query.
 */
bool
parseSQLAction(const char *query, LogicalMessageMetadata *metadata)
{
	metadata->action = STREAM_ACTION_UNKNOWN;

	if (strcmp(query, "") == 0)
	{
		return true;
	}

	char *message = NULL;
	char *begin = strstr(query, OUTPUT_BEGIN);
	char *commit = strstr(query, OUTPUT_COMMIT);
	char *rollback = strstr(query, OUTPUT_ROLLBACK);
	char *switchwal = strstr(query, OUTPUT_SWITCHWAL);
	char *keepalive = strstr(query, OUTPUT_KEEPALIVE);
	char *endpos = strstr(query, OUTPUT_ENDPOS);

	/* do we have a BEGIN or a COMMIT message to parse metadata of? */
	if (query == begin)
	{
		metadata->action = STREAM_ACTION_BEGIN;
		message = begin + strlen(OUTPUT_BEGIN);
	}
	else if (query == commit)
	{
		metadata->action = STREAM_ACTION_COMMIT;
		message = commit + strlen(OUTPUT_COMMIT);
	}
	else if (query == rollback)
	{
		metadata->action = STREAM_ACTION_ROLLBACK;
		message = rollback + strlen(OUTPUT_ROLLBACK);
	}
	else if (query == switchwal)
	{
		metadata->action = STREAM_ACTION_SWITCH;
		message = switchwal + strlen(OUTPUT_SWITCHWAL);
	}
	else if (query == keepalive)
	{
		metadata->action = STREAM_ACTION_KEEPALIVE;
		message = keepalive + strlen(OUTPUT_KEEPALIVE);
	}
	else if (query == endpos)
	{
		metadata->action = STREAM_ACTION_ENDPOS;
		message = endpos + strlen(OUTPUT_ENDPOS);
	}

	if (message != NULL)
	{
		JSON_Value *json = json_parse_string(message);

		if (!parseMessageMetadata(metadata, message, json, true))
		{
			/* errors have already been logged */
			return false;
		}


		return true;
	}

	/*
	 * So the SQL Action is a DML (or a TRUNCATE).
	 */
	size_t tLen = sizeof(TRUNCATE) - 1;
	size_t pLen = sizeof(PREPARE) - 1;
	size_t eLen = sizeof(EXECUTE) - 1;

	if (strncmp(query, TRUNCATE, tLen) == 0)
	{
		metadata->action = STREAM_ACTION_TRUNCATE;
	}
	else if (strncmp(query, PREPARE, pLen) == 0)
	{
		char *spc = strchr(query + pLen, ' ');

		if (spc == NULL)
		{
			log_error("Failed to parse PREPARE statement: %s", query);
			return false;
		}

		/* make a copy of just the hexadecimal string */
		int len = spc - (query + pLen);
		char str[BUFSIZE] = { 0 };

		sformat(str, sizeof(str), "%.*s", len, query + pLen);

		uint32_t hash = 0;

		if (!hexStringToUInt32(str, &hash))
		{
			log_error("Failed to parse PREPARE statement name: %s", query);
			return false;
		}

		metadata->hash = hash;

		size_t iLen = sizeof(INSERT) - 1;
		size_t uLen = sizeof(UPDATE) - 1;
		size_t dLen = sizeof(DELETE) - 1;

		if (strncmp(spc + 1, INSERT, iLen) == 0)
		{
			/* skip ' AS ' and point to INSERT */
			metadata->stmt = spc + 1 + 3;
			metadata->action = STREAM_ACTION_INSERT;
		}
		else if (strncmp(spc + 1, UPDATE, uLen) == 0)
		{
			/* skip ' AS ' and point to UPDATE */
			metadata->stmt = spc + 1 + 3;
			metadata->action = STREAM_ACTION_UPDATE;
		}
		else if (strncmp(spc + 1, DELETE, dLen) == 0)
		{
			/* skip ' AS ' and point to DELETE */
			metadata->stmt = spc + 1 + 3;
			metadata->action = STREAM_ACTION_DELETE;
		}
	}
	else if (strncmp(query, EXECUTE, eLen) == 0)
	{
		metadata->action = STREAM_ACTION_EXECUTE;

		char *json = strchr(query + eLen, '[');

		if (json == NULL)
		{
			log_error("Failed to parse EXECUTE statement: %s", query);
			return false;
		}

		/* make a copy of just the hexadecimal string */
		int len = json - (query + eLen);
		char str[BUFSIZE] = { 0 };

		sformat(str, sizeof(str), "%.*s", len, query + pLen);

		uint32_t hash = 0;

		if (!hexStringToUInt32(str, &hash))
		{
			log_error("Failed to parse EXECUTE statement name: %s", query);
			return false;
		}

		metadata->hash = hash;

		/* chomp ; at the end of the query string */
		len = strlen(json) - 1;
		size_t bytes = len + 1;

		metadata->jsonBuffer = (char *) calloc(bytes, sizeof(char));

		if (metadata->jsonBuffer == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}

		sformat(metadata->jsonBuffer, bytes, "%.*s", len, json);
	}

	if (metadata->action == STREAM_ACTION_UNKNOWN)
	{
		log_error("Failed to parse action from query: %s", query);
		return false;
	}

	return true;
}


/*
 * stream_apply_find_durable_lsn fetches the LSN for the current durable
 * location on the target system using pg_replication_origin_progress.
 */
bool
stream_apply_find_durable_lsn(StreamApplyContext *context, uint64_t *durableLSN)
{
	uint64_t flushLSN = InvalidXLogRecPtr;

	bool flush = true;

	if (!pgsql_replication_origin_progress(&(context->controlPgConn),
										   context->origin,
										   flush,
										   &flushLSN))
	{
		/* errors have already been logged */
		log_error("Failed to retrieve origin progress, "
				  "see above for details");
		return false;
	}

	*durableLSN = flushLSN;

	return true;
}


/*
 * readTxnCommitLSN ensures metadata has transaction COMMIT LSN by fetching it
 * from metadata file if it is not present
 */
static bool
readTxnCommitLSN(LogicalMessageMetadata *metadata,
				 const char *dir,
				 bool *txnCommitLSNFound)
{
	/* if txnCommitLSN is invalid, then fetch it from txn metadata file */
	if (metadata->txnCommitLSN != InvalidXLogRecPtr)
	{
		*txnCommitLSNFound = true;
		return true;
	}

	char txnfilename[MAXPGPATH] = { 0 };

	if (!computeTxnMetadataFilename(metadata->xid,
									dir,
									txnfilename))
	{
		/* errors have already been logged */
		return false;
	}

	if (!file_exists(txnfilename))
	{
		*txnCommitLSNFound = false;
		return true;
	}

	log_debug("stream_apply_sql: BEGIN message without a commit LSN, "
			  "fetching commit LSN from transaction metadata file \"%s\"",
			  txnfilename);

	LogicalMessageMetadata txnMetadata = { .xid = metadata->xid };

	if (!parseTxnMetadataFile(txnfilename, &txnMetadata))
	{
		/* errors have already been logged */
		return false;
	}

	*txnCommitLSNFound = true;
	metadata->txnCommitLSN = txnMetadata.txnCommitLSN;

	return true;
}


/*
 * parseTxnMetadataFile returns the transaction metadata content for the given
 * metadata filename.
 */
static bool
parseTxnMetadataFile(const char *filename, LogicalMessageMetadata *metadata)
{
	/* store xid as it will be overwritten while parsing metadata */
	uint32_t xid = metadata->xid;

	if (xid == 0)
	{
		log_error("BUG: parseTxnMetadataFile is called with "
				  "transaction xid: %lld", (long long) xid);
		return false;
	}

	char *txnMetadataContent = NULL;
	long size = 0L;

	if (!read_file(filename, &txnMetadataContent, &size))
	{
		/* errors have already been logged */
		return false;
	}

	JSON_Value *json = json_parse_string(txnMetadataContent);

	if (!parseMessageMetadata(metadata, txnMetadataContent, json, true))
	{
		/* errors have already been logged */
		return false;
	}


	if (metadata->txnCommitLSN == InvalidXLogRecPtr ||
		metadata->xid != xid ||
		IS_EMPTY_STRING_BUFFER(metadata->timestamp))
	{
		log_error("Failed to parse metadata for transaction metadata file "
				  "\"%s\": %s", filename, txnMetadataContent);
		return false;
	}

	return true;
}


/*
 *  computeTxnMetadataFilename computes the file path for transaction metadata
 *  based on its transaction id
 */
static bool
computeTxnMetadataFilename(uint32_t xid, const char *dir, char *filename)
{
	if (dir == NULL)
	{
		log_error("BUG: computeTxnMetadataFilename is called with "
				  "directory: NULL");
		return false;
	}

	if (xid == 0)
	{
		log_error("BUG: computeTxnMetadataFilename is called with "
				  "transaction xid: %lld", (long long) xid);
		return false;
	}

	sformat(filename, MAXPGPATH, "%s/%lld.json", dir, (long long) xid);

	return true;
}


/*
 * writeTxnCommitMetadata writes the transaction metadata to a file in the given
 * directory
 */
static bool
writeTxnCommitMetadata(LogicalMessageMetadata *mesg, const char *dir)
{
	char txnfilename[MAXPGPATH] = { 0 };

	if (mesg->action != STREAM_ACTION_COMMIT)
	{
		log_error("BUG: writeTxnCommitMetadata is called with "
				  "action: %s", StreamActionToString(mesg->action));
		return false;
	}

	if (!computeTxnMetadataFilename(mesg->xid, dir, txnfilename))
	{
		/* errors have already been logged */
		return false;
	}

	log_debug("stream_write_commit_metadata_file: writing transaction "
			  "metadata file \"%s\" with commit lsn %X/%X",
			  txnfilename,
			  LSN_FORMAT_ARGS(mesg->lsn));

	char contents[BUFSIZE] = { 0 };

	sformat(contents, BUFSIZE,
			"{\"xid\":%lld,\"commit_lsn\":\"%X/%X\",\"timestamp\":\"%s\"}\n",
			(long long) mesg->xid,
			LSN_FORMAT_ARGS(mesg->lsn),
			mesg->timestamp);

	/* write the metadata to txnfilename */
	if (!write_file(contents, strlen(contents), txnfilename))
	{
		log_error("Failed to write file \"%s\"", txnfilename);
		return false;
	}

	return true;
}


/* what stream apply --target - prints of the transactions of the raw spool */
typedef struct SpoolPrinted
{
	FILE *out;
	StreamPrepared prepared;
} SpoolPrinted;


static bool
stream_apply_spool_print(void *context, ReplayDBStmt *s)
{
	SpoolPrinted *printed = (SpoolPrinted *) context;

	switch (s->action)
	{
		case STREAM_ACTION_BEGIN:
		{
			fformat(printed->out, "BEGIN\n");
			return true;
		}

		case STREAM_ACTION_COMMIT:
		{
			fformat(printed->out, "COMMIT\n");
			return true;
		}

		default:
		{
			return stream_apply_print_stmt(printed->out, s,
										   &(printed->prepared));
		}
	}
}


/*
 * stream_apply_spool_to_stdout prints the statements of the raw spool as
 * stream_apply_to_stdout prints those of the SQLite path. It waits for
 * nothing: a spool that holds no further transaction ends the output.
 */
bool
stream_apply_spool_to_stdout(StreamSpecs *specs, FILE *out)
{
	SpoolReader reader = { 0 };
	SpoolPrinted printed = { .out = out };

	bool ok = spool_reader_open(&reader, specs->paths.dir, InvalidXLogRecPtr);

	while (ok)
	{
		bool found = false;

		if (!spool_reader_next(&reader, &found))
		{
			/* errors have already been logged */
			ok = false;
			break;
		}

		if (!found)
		{
			break;
		}

		if (!stream_spool_statements(specs, &reader,
									 &stream_apply_spool_print, &printed))
		{
			/* errors have already been logged */
			ok = false;
			break;
		}

		if (specs->endpos != InvalidXLogRecPtr &&
			specs->endpos <= reader.record.endLSN)
		{
			break;
		}
	}

	(void) spool_reader_close(&reader);

	return ok;
}


/*
 * stream_apply_to_stdout reads the replayDB stmt + replay tables and writes
 * the SQL that would normally be sent to the target Postgres to the given
 * FILE * (typically stdout).
 *
 * This mirrors pg_restore --no-target behaviour: useful for debugging and for
 * unit-testing the apply read path without an actual database connection.
 *
 * Output format per transaction:
 *
 *   BEGIN
 *   PREPARE <stmt_name> AS <sql_template>;
 *   EXECUTE <stmt_name> (arg1, arg2, ...);
 *   ...
 *   COMMIT
 */
bool
stream_apply_to_stdout(StreamSpecs *specs, FILE *out)
{
	DatabaseCatalog *replayDB = specs->replayDB;

	if (replayDB == NULL || replayDB->db == NULL)
	{
		log_error("BUG: stream_apply_to_stdout: replayDB is NULL");
		return false;
	}

	if (!semaphore_lock(&(replayDB->sema)))
	{
		/* errors have already been logged */
		return false;
	}

	ReplayDBReplayIterator iter = { 0 };

	iter.catalog = replayDB;
	iter.previousLSN = InvalidXLogRecPtr;   /* start from the beginning */
	iter.endpos = specs->endpos;

	if (!ld_store_iter_replay_init(&iter))
	{
		(void) semaphore_unlock(&(replayDB->sema));
		return false;
	}

	bool inTxn = false;
	StreamPrepared prepared = { 0 };

	for (;;)
	{
		if (!ld_store_iter_replay_next(&iter))
		{
			/* errors have already been logged */
			(void) semaphore_unlock(&(replayDB->sema));
			return false;
		}

		ReplayDBStmt *s = iter.current;

		if (s == NULL)
		{
			break;  /* no more rows */
		}

		switch (s->action)
		{
			case STREAM_ACTION_BEGIN:
			{
				fformat(out, "BEGIN\n");
				inTxn = true;
				break;
			}

			case STREAM_ACTION_COMMIT:
			{
				fformat(out, "COMMIT\n");
				inTxn = false;

				/* stop at endpos */
				if (specs->endpos != InvalidXLogRecPtr &&
					specs->endpos <= s->lsn)
				{
					goto done;
				}

				break;
			}

			case STREAM_ACTION_ROLLBACK:
			{
				fformat(out, "ROLLBACK\n");
				inTxn = false;
				break;
			}

			case STREAM_ACTION_INSERT:
			case STREAM_ACTION_UPDATE:
			case STREAM_ACTION_DELETE:
			case STREAM_ACTION_TRUNCATE:
			{
				if (!stream_apply_print_stmt(out, s, &prepared))
				{
					/* errors have already been logged */
					(void) semaphore_unlock(&(replayDB->sema));
					return false;
				}

				break;
			}

			default:
			{
				/* KEEPALIVE, SWITCH, ENDPOS: skip */
				break;
			}
		}
	}

done:
	if (inTxn)
	{
		/* unterminated transaction at end of file — emit ROLLBACK */
		fformat(out, "ROLLBACK\n");
	}

	(void) semaphore_unlock(&(replayDB->sema));

	if (fflush(out) != 0)
	{
		log_error("stream_apply_to_stdout: fflush failed: %m");
		return false;
	}

	return true;
}


/*
 * stream_apply_print_stmt prints a DML replay row as stream apply --target -
 * does: a PREPARE the first time its hash comes, then an EXECUTE.
 */
bool
stream_apply_print_stmt(FILE *out, ReplayDBStmt *s, StreamPrepared *prepared)
{
	if (s->stmt == NULL || s->data == NULL)
	{
		/* no SQL template or args: skip */
		return true;
	}

	/* PREPARE once per distinct hash */
	bool alreadyPrepared = false;

	for (int i = 0; i < prepared->count; i++)
	{
		if (prepared->hashes[i] == s->hash)
		{
			alreadyPrepared = true;
			break;
		}
	}

	if (!alreadyPrepared)
	{
		char name[NAMEDATALEN] = { 0 };
		sformat(name, sizeof(name), "%x", s->hash);

		fformat(out, "PREPARE %s AS %s;\n", name, s->stmt);

		if (prepared->count < STREAM_PRINT_MAX_PREPARED)
		{
			prepared->hashes[prepared->count++] = s->hash;
		}
	}

	/* EXECUTE with args */
	char name[NAMEDATALEN] = { 0 };
	sformat(name, sizeof(name), "%x", s->hash);

	/*
	 * Parse the JSON array of argument values and format them as
	 * a comma-separated list: EXECUTE name ('v1', 'v2', NULL, ...)
	 */
	JSON_Value *js = json_parse_string(s->data);

	if (js == NULL ||
		json_value_get_type(js) != JSONArray)
	{
		log_error("stream_apply_print_stmt: failed to parse "
				  "args JSON for replay id %lld: %s",
				  (long long) s->id, s->data);
		json_value_free(js);
		return false;
	}

	JSON_Array *jsArray = json_value_get_array(js);
	int count = json_array_get_count(jsArray);

	/* EXECUTE name () is a syntax error */
	fformat(out, count > 0 ? "EXECUTE %s (" : "EXECUTE %s", name);

	for (int i = 0; i < count; i++)
	{
		const char *val = json_array_get_string(jsArray, i);

		if (i > 0)
		{
			fformat(out, ", ");
		}

		if (val == NULL)
		{
			fformat(out, "NULL");
		}
		else
		{
			fformat(out, "'%s'", val);
		}
	}

	fformat(out, count > 0 ? ")\n" : "\n");

	json_value_free(js);
	return true;
}


/*
 * stream_apply_stdin reads SQL text from stdin (as produced by
 * `pgcopydb stream transform - -`) and applies each statement to the target
 * database.  This is the legacy Unix-pipe path:
 *
 *   pgcopydb stream receive --to-stdout  \
 *     | pgcopydb stream transform - -    \
 *     | pgcopydb stream apply -
 *
 * Each line is parsed with parseSQLAction to determine the action, then
 * handed to stream_apply_sql.  The transform step always includes
 * "commit_lsn" in BEGIN lines, so readTxnCommitLSN never needs to read
 * a .txnmeta file.
 */
bool
stream_apply_stdin(StreamSpecs *specs, StreamApplyContext *context)
{
	char line[BUFSIZE * 16];

	while (fgets(line, sizeof(line), stdin) != NULL)
	{
		/* strip trailing newline */
		int len = strlen(line);

		if (len > 0 && line[len - 1] == '\n')
		{
			line[--len] = '\0';
		}

		if (len == 0)
		{
			continue;
		}

		LogicalMessageMetadata metadata = { 0 };

		if (!parseSQLAction(line, &metadata))
		{
			log_error("stream_apply_stdin: failed to parse line: %s", line);
			return false;
		}

		if (metadata.action == STREAM_ACTION_UNKNOWN)
		{
			/* not a recognised control line — skip silently */
			continue;
		}

		if (!stream_apply_sql(context, &metadata, line))
		{
			/* errors have already been logged */
			return false;
		}

		if (context->reachedEndPos)
		{
			log_info("stream_apply_stdin: reached end position %X/%X",
					 LSN_FORMAT_ARGS(context->endpos));
			break;
		}
	}

	return true;
}
