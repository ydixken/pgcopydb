/*
 * src/bin/pgcopydb/stream.c
 *     Implementation of a CLI to copy a database between two Postgres instances
 */

#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "postgres.h"
#include "postgres_fe.h"
#include "access/xlog_internal.h"
#include "access/xlogdefs.h"
#include "pqexpbuffer.h"

#include "parson.h"

#include "cli_common.h"
#include "cli_root.h"
#include "copydb.h"
#include "env_utils.h"
#include "ld_ipc.h"
#include "ld_pgoutput.h"
#include "ld_store.h"
#include "ld_stream.h"
#include "lock_utils.h"
#include "log.h"
#include "parsing_utils.h"
#include "pg_utils.h"
#include "pgsql_timeline.h"
#include "pidfile.h"
#include "schema.h"
#include "signals.h"
#include "string_utils.h"
#include "summary.h"


/*
 * stream_init_specs initializes Change Data Capture streaming specifications
 * from a copyDBSpecs structure.
 */
bool
stream_init_specs(StreamSpecs *specs,
				  CDCPaths *paths,
				  ConnStrings *connStrings,
				  ReplicationSlot *slot,
				  char *origin,
				  uint64_t endpos,
				  LogicalStreamMode mode,
				  DatabaseCatalog *sourceDB,
				  DatabaseCatalog *outputDB,
				  DatabaseCatalog *replayDB,
				  bool stdin,
				  bool stdout,
				  bool logSQL,
				  bool replayNoOpUpdates,
				  SourceFilters *filters,
				  DatabaseCatalog *targetDB)
{
	/* just copy into StreamSpecs what's been initialized in copySpecs */
	specs->mode = mode;
	specs->stdIn = stdin;
	specs->stdOut = stdout;
	specs->logSQL = logSQL;
	specs->replayNoOpUpdates = replayNoOpUpdates;

	/*
	 * Initialize pipe fds to -1 so that callers can safely test
	 * "pipe_rt[0] >= 0" or "pipe_rt[1] >= 0" to detect whether pipes
	 * have been created.  Zero-init would leave them at 0 (stdin/stdout)
	 * which is a valid open fd and causes false positives in select() and
	 * write() calls.
	 */
	specs->pipe_rt[0] = -1;
	specs->pipe_rt[1] = -1;

	specs->paths = *paths;
	specs->endpos = endpos;

	/*
	 * Open the specified sourceDB catalog.
	 */
	specs->sourceDB = sourceDB;
	specs->outputDB = outputDB;
	specs->replayDB = replayDB;
	specs->targetDB = targetDB;

	if (!catalog_init(specs->sourceDB))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Copy the given ReplicationSlot: it comes from command line parsing, or
	 * from a previous command that created it and saved information to file.
	 * Such a sprevious command could be: pgcopydb snapshot --follow.
	 */
	specs->slot = *slot;

	switch (specs->slot.plugin)
	{
		case STREAM_PLUGIN_TEST_DECODING:
		{
			KeyVal options = {
				.count = 1,
				.keywords = {
					"include-xids"
				},
				.values = {
					"true"
				}
			};

			specs->pluginOptions = options;
			break;
		}

		case STREAM_PLUGIN_WAL2JSON:
		{
			KeyVal options = {
				/* we ignore the last keyword and value if the option is not set */
				.count = specs->slot.wal2jsonNumericAsString ? 7 : 6,
				.keywords = {
					"format-version",
					"include-xids",
					"include-schemas",
					"include-transaction",
					"include-types",
					"filter-tables",
					"numeric-data-types-as-string"
				},
				.values = {
					"2",
					"true",
					"true",
					"true",
					"true",
					"pgcopydb.*",
					"true"
				}
			};

			specs->pluginOptions = options;

			/*
			 * Build wal2json filter-tables value from user-specified filters.
			 * pgcopydb.* is always excluded; user exclusions are appended.
			 * For include-only filters we also add an add-tables option so
			 * wal2json only emits changes for the specified tables/schemas.
			 */
			strlcpy(specs->wal2jsonFilterTables,
					"pgcopydb.*",
					sizeof(specs->wal2jsonFilterTables));

			if (filters != NULL)
			{
				if (filters->type == SOURCE_FILTER_TYPE_EXCL ||
					filters->type == SOURCE_FILTER_TYPE_LIST_EXCL ||
					filters->type == SOURCE_FILTER_TYPE_LIST_NOT_INCL)
				{
					for (int i = 0; i < filters->excludeSchemaList.count; i++)
					{
						char entry[BUFSIZE] = { 0 };
						sformat(entry, sizeof(entry), ",%s.*",
								filters->excludeSchemaList.array[i].nspname);
						strlcat(specs->wal2jsonFilterTables, entry,
								sizeof(specs->wal2jsonFilterTables));
					}

					for (int i = 0; i < filters->excludeTableList.count; i++)
					{
						char entry[BUFSIZE] = { 0 };
						sformat(entry, sizeof(entry), ",%s.%s",
								filters->excludeTableList.array[i].nspname,
								filters->excludeTableList.array[i].relname);
						strlcat(specs->wal2jsonFilterTables, entry,
								sizeof(specs->wal2jsonFilterTables));
					}
				}
				else if (filters->type == SOURCE_FILTER_TYPE_INCL)
				{
					bool first = true;

					for (int i = 0; i < filters->includeOnlySchemaList.count; i++)
					{
						char entry[BUFSIZE] = { 0 };
						sformat(entry, sizeof(entry), "%s%s.*",
								first ? "" : ",",
								filters->includeOnlySchemaList.array[i].nspname);
						strlcat(specs->wal2jsonAddTables, entry,
								sizeof(specs->wal2jsonAddTables));
						first = false;
					}

					for (int i = 0; i < filters->includeOnlyTableList.count; i++)
					{
						char entry[BUFSIZE] = { 0 };
						sformat(entry, sizeof(entry), "%s%s.%s",
								first ? "" : ",",
								filters->includeOnlyTableList.array[i].nspname,
								filters->includeOnlyTableList.array[i].relname);
						strlcat(specs->wal2jsonAddTables, entry,
								sizeof(specs->wal2jsonAddTables));
						first = false;
					}

					if (!IS_EMPTY_STRING_BUFFER(specs->wal2jsonAddTables))
					{
						int idx = specs->pluginOptions.count;
						specs->pluginOptions.keywords[idx] = "add-tables";
						specs->pluginOptions.values[idx] = specs->wal2jsonAddTables;
						specs->pluginOptions.count++;
					}
				}
			}

			/* Point filter-tables at our stable buffer (index 5) */
			specs->pluginOptions.values[5] = specs->wal2jsonFilterTables;

			break;
		}

		case STREAM_PLUGIN_PGOUTPUT:
		{
			KeyVal options = {
				.count = 2,
				.keywords = {
					"proto_version",
					"publication_names"
				},
				.values = {
					"1",
					specs->slot.publicationName
				}
			};

			specs->pluginOptions = options;
			break;
		}

		default:
		{
			log_error("Unknown logical decoding output plugin \"%s\"",
					  OutputPluginToString(slot->plugin));
			return false;
		}
	}

	if (filters != NULL)
	{
		specs->filters = *filters;
	}

	strlcpy(specs->origin, origin, sizeof(specs->origin));

	specs->connStrings = connStrings;

	if (specs->connStrings->source_pguri != NULL &&
		!buildReplicationURI(specs->connStrings->source_pguri,
							 &(specs->connStrings->logrep_pguri)))
	{
		/* errors have already been logged */
		return false;
	}

	log_trace("stream_init_specs: %s(%d)",
			  OutputPluginToString(slot->plugin),
			  specs->pluginOptions.count);

	/*
	 * Now prepare for the follow mode sub-process management.
	 *
	 * 2-process pipeline: receive (prefetch) and apply (catchup).
	 * Apply performs inline transform — no separate transform subprocess.
	 *
	 * In replay mode (no live Postgres), we use "replay" instead of "apply"
	 * since there's no target database involved.
	 */
	bool replayMode = specs->mode == STREAM_MODE_REPLAY;

	FollowSubProcess prefetch = {
		.name = "receive",
		.command = &follow_start_prefetch,
		.pid = -1
	};

	FollowSubProcess catchup = {
		.name = replayMode ? "replay" : "apply",
		.command = &follow_start_catchup,
		.pid = -1
	};

	specs->prefetch = prefetch;
	specs->catchup = catchup;

	/*
	 * In replay mode, the receive and apply processes communicate via a Unix
	 * pipe.  Set up the stdin/stdout flags accordingly.
	 */
	if (specs->mode == STREAM_MODE_REPLAY)
	{
		specs->stdIn = true;
		specs->stdOut = true;
	}

	return true;
}


/*
 * stream_init_for_mode initializes StreamSpecs bits that relate to the
 * streaming mode choosen, allowing to switch back and forth between CATCHUP
 * and REPLAY modes.
 */
bool
stream_init_for_mode(StreamSpecs *specs, LogicalStreamMode mode)
{
	if (specs->mode == STREAM_MODE_CATCHUP && mode == STREAM_MODE_REPLAY)
	{
		specs->stdIn = true;
		specs->stdOut = true;
	}
	else if (specs->mode == STREAM_MODE_REPLAY && mode == STREAM_MODE_CATCHUP)
	{
		specs->stdIn = false;
		specs->stdOut = false;

		/* we keep the transform queue around */
	}
	else
	{
		log_error("BUG: stream_init_for_mode(%d, %d)", specs->mode, mode);
		return false;
	}

	/* the re-init for the new mode has been done now, register that */
	specs->mode = mode;

	return true;
}


/*
 * LogicalStreamModeToString returns a string representation for the mode.
 */
char *
LogicalStreamModeToString(LogicalStreamMode mode)
{
	switch (mode)
	{
		case STREAM_MODE_UNKNOW:
		{
			return "unknown stream mode";
		}

		case STREAM_MODE_RECEIVE:
		{
			return "receive";
		}

		case STREAM_MODE_PREFETCH:
		{
			return "prefetch";
		}

		case STREAM_MODE_CATCHUP:
		{
			return "catchup";
		}

		case STREAM_MODE_REPLAY:
		{
			return "replay";
		}

		default:
		{
			log_error("BUG: LogicalStreamModeToString(%d)", mode);
			return "unknown stream mode";
		}
	}

	/* keep compiler happy */
	return "unknown stream mode";
}


/*
 * stream_uses_raw_spool routes a run to the raw spool: plugin pgoutput,
 * --follow-mode performance and not a WAL worker process. The option parsers
 * refuse the other two combinations, so this is also a last line of defence.
 */
bool
stream_uses_raw_spool(StreamSpecs *specs)
{
	return specs->followMode == FOLLOW_MODE_PERFORMANCE &&
		   specs->slot.plugin == STREAM_PLUGIN_PGOUTPUT &&
		   !specs->walWorker;
}


/*
 * stream_check_in_out checks that the stdIn and stdOut file descriptors are
 * still valid: EBADF could happen when a PIPE is Broken for lack of a
 * reader/writer process.
 */
bool
stream_check_in_out(StreamSpecs *specs)
{
	if (specs->shared != NULL && specs->walSupervisor > 0 &&
		getppid() != specs->walSupervisor)
	{
		log_error("Parent process %d exited during receive", specs->walSupervisor);
		return false;
	}

	if (specs->stdIn)
	{
		char buf[0];

		if (read(fileno(specs->in), buf, 0) != 0)
		{
			log_error("Failed to read from input PIPE: %m");
			return false;
		}
	}

	if (specs->stdOut)
	{
		char buf[0];

		if (fwrite(buf, sizeof(char), 0, specs->in) != 0)
		{
			log_error("Failed to write to output PIPE: %m");
			return false;
		}

		if (fflush(specs->out) != 0)
		{
			log_error("Failed to flush output PIPE: %m");
			return false;
		}
	}

	return true;
}


/*
 * stream_signal_upstream_done writes the 8-byte big-endian done-LSN to
 * pipe_rt[1] then closes it.  This is the single out-of-band lifecycle
 * signal from receive→transform and from transform→apply.  A WAL worker
 * writes confirm_lsn after it, in the same write.
 *
 * Pattern inspired by PostgreSQL's postmaster_alive_fds: the write end is held
 * open by the upstream process and closed on exit.  Downstream uses select()
 * on the read end and treats EOF (write-end closed) as "upstream died".
 * We additionally write the final LSN so downstream can drain cleanly.
 */
bool
stream_signal_upstream_done(StreamSpecs *specs, uint64_t done_lsn,
							uint64_t confirm_lsn)
{
	int pipe_write_fd = specs->pipe_rt[1];

	if (pipe_write_fd <= 0)
	{
		return true;  /* -1 = no pipe; 0 = stdin (not a write pipe) */
	}

	/* Network byte order: big-endian 64-bit LSNs */
	uint64_t wire[2] = { pg_hton64(done_lsn), pg_hton64(confirm_lsn) };
	ssize_t size = specs->walWorker ? sizeof(wire) : sizeof(wire[0]);

	ssize_t n = write(pipe_write_fd, wire, size);
	if (n != size)
	{
		/* EPIPE = downstream already gone; not fatal */
		if (errno != EPIPE)
		{
			log_warn("stream_signal_upstream_done: write(%d) returned %zd: %m",
					 pipe_write_fd, n);
		}
	}

	close(pipe_write_fd);
	specs->pipe_rt[1] = -1;  /* prevent double-close */

	return true;
}


/*
 * stream_recv_upstream_done reads the lifecycle signal from pipe_read_fd.
 * Should be called once select() reports the fd readable.
 *
 * Sets specs->upstream_done = true and specs->upstream_done_lsn.
 * On EOF without data (upstream crashed), sets upstream_done_lsn = 0.
 */
bool
stream_recv_upstream_done(StreamSpecs *specs, int pipe_read_fd)
{
	uint64_t wire[2] = { 0 };
	ssize_t size = specs->walWorker ? sizeof(wire) : sizeof(wire[0]);
	ssize_t n = read(pipe_read_fd, wire, size);

	specs->upstream_done = true;

	if (n == size)
	{
		specs->upstream_done_lsn = pg_ntoh64(wire[0]);
		specs->upstream_confirm_lsn = pg_ntoh64(wire[1]);
		log_info("Upstream done signal received: final LSN %X/%X",
				 LSN_FORMAT_ARGS(specs->upstream_done_lsn));
	}
	else if (n == 0)
	{
		/* EOF: upstream closed without writing — treat as "done at 0" */
		specs->upstream_done_lsn = 0;
		log_warn("Upstream pipe closed without done-LSN (upstream crashed?)");
	}
	else
	{
		log_error("stream_recv_upstream_done: read(%d) returned %zd: %m",
				  pipe_read_fd, n);
		specs->upstream_done_lsn = 0;
	}

	close(pipe_read_fd);
	return true;
}


/*
 * stream_init_context initializes a LogicalStreamContext.
 */
bool
stream_init_context(StreamSpecs *specs)
{
	StreamContext *privateContext = &(specs->private);

	privateContext->specs = specs;       /* back-pointer for pipe signalling */
	privateContext->endpos = specs->endpos;
	privateContext->startpos = specs->startpos;

	privateContext->mode = specs->mode;

	/* record the plugin so the receive and transform paths both dispatch correctly */
	privateContext->plugin = specs->slot.plugin;

	privateContext->paths = specs->paths;

	privateContext->connStrings = specs->connStrings;

	/*
	 * TODO: get rid of WalSegSz entirely. In the meantime, have it set to a
	 * fixed value as in the old Postgres versions.
	 */
	privateContext->WalSegSz = 16 * 1024 * 1024;

	/*
	 * When using PIPEs for inter-process communication, makes sure the PIPEs
	 * are ready for us to use and not broken, as in EBADF.
	 */
	privateContext->stdIn = specs->stdIn;
	privateContext->stdOut = specs->stdOut;

	privateContext->in = specs->in;
	privateContext->out = specs->out;

	if (!stream_check_in_out(specs))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * When streaming is resumed, transactions are sent in full even if we wrote
	 * and flushed a transactions partially in previous command. This implies
	 * that, if the last message is B/I/U/D/T, the streaming resumes from the
	 * same transaction and there's a need to skip some messages.
	 *
	 * However, note that if the last message is COMMIT, the streaming will
	 * resume from the next transaction.
	 */
	privateContext->metadata.action = STREAM_ACTION_UNKNOWN;
	privateContext->previous.action = STREAM_ACTION_UNKNOWN;

	privateContext->lastWriteTime = 0;

	/*
	 * Initializing maxWrittenLSN as startpos at the beginning of migration or
	 * when resuming from interruption where it will be equal to
	 * consistent_point or LSN of last message in latest.json respectively.
	 *
	 * maxWrittenLSN helps in ensuring that we don't write to a previous JSON
	 * file during streaming. Even though we haven't written anything before the
	 * beginning of migration, initializing with startpos serves as sensible
	 * boundary. This is because apply process starts applying changes from the
	 * SQL file with name computed from startpos.
	 *
	 * This initialization is particularly useful during the beginning of
	 * migration, where some messages may have LSNs less than the
	 * consistent_point. These messages may be located in a previous WAL file
	 * compared to the startpos, and we ensure that we start writing to a file
	 * of startpos.
	 */
	privateContext->maxWrittenLSN = specs->startpos;

	/* performance mode on pgoutput writes the raw spool, and no output.db */
	privateContext->rawSpool = stream_uses_raw_spool(specs);

	/* transform/apply needs catalog lookups (pkey, type oid) */
	privateContext->sourceDB = specs->sourceDB;
	privateContext->outputDB = specs->outputDB;
	privateContext->replayDB = specs->replayDB;

	return true;
}


/*
 * stream_init_timeline registers the timeline history information into our
 * SQLite catalogs, and opens (and initializes if needed) the current replayDB
 * SQLite file.
 */
bool
stream_init_timeline(StreamSpecs *specs, LogicalStreamClient *stream)
{
	DatabaseCatalog *sourceDB = specs->sourceDB;

	if (!parse_timeline_history_file(stream->system.timelineHistoryFilename,
									 sourceDB,
									 stream->system.timeline))
	{
		log_error("Failed to parse timeline history file \"%s\": "
				  "see above for details",
				  specs->system.timelineHistoryFilename);
		return false;
	}

	/* publish the stream client Identify System information in the specs */
	specs->system = stream->system;
	specs->private.timeline = stream->system.timeline;

	/* the raw spool takes the place of output.db, and the apply reads it */
	if (stream_uses_raw_spool(specs))
	{
		bool spoolWasOpen = specs->private.spoolOpen;

		if (!stream_open_raw_spool(specs, stream))
		{
			/* errors have already been logged */
			return false;
		}

		/*
		 * After the start cut, never before: a worker that reads this row
		 * opens its reader again, and between the unlink and the create of the
		 * last segment it would log an error for a file that comes back.
		 */
		if (!spoolWasOpen)
		{
			bool started = pipeline_state_start(specs->sourceDB, "receive",
												specs->startpos);
			if (specs->shared != NULL)
			{
				if (!started)
				{
					return false;
				}
				shared_store(&specs->shared->receiveReady, 1);
			}
		}

		return true;
	}

	/* now that we have the current timeline and startpos lsn, open output.db */
	if (!ld_store_open_outputdb(specs))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * stream_open_raw_spool opens the spool of performance mode, whose start
 * reports the position of the last transaction it holds. A reconnect keeps the
 * open spool, which the rewind cut back to that transaction.
 */
bool
stream_open_raw_spool(StreamSpecs *specs, LogicalStreamClient *stream)
{
	StreamContext *privateContext = &(specs->private);

	if (!stream_uses_raw_spool(specs) || privateContext->spoolOpen)
	{
		return true;
	}

	/* the start checks its cut against these, and a zero bounds nothing */
	if (specs->maxReplayDBSize == 0)
	{
		log_error("BUG: receive opens the spool of \"%s\" with no segment size",
				  specs->paths.dir);
		return false;
	}

	if (!spool_writer_open(&(privateContext->spool),
						   specs->paths.dir,
						   stream->system.identifier,
						   stream->system.timeline,
						   specs->confirmedFlushLSN,
						   specs->maxReplayDBSize,
						   specs->storedW))
	{
		/* errors have already been logged */
		return false;
	}

	privateContext->spoolOpen = true;
	if (specs->shared != NULL)
	{
		/* Resume can have a durable backlog before the next source message. */
		shared_store(&specs->shared->durableSeq, privateContext->spool.nextSeq - 1);
	}
	privateContext->lastDurableCommitLSN =
		Max(privateContext->lastDurableCommitLSN,
			privateContext->spool.lastEndLSN);

	return true;
}


/*
 * startLogicalStreaming opens a replication connection to the given source
 * database and issues the START REPLICATION command there.
 */
bool
startLogicalStreaming(StreamSpecs *specs)
{
	/* prepare the stream options */
	LogicalStreamClient stream = { 0 };

	stream.pluginOptions = specs->pluginOptions;
	stream.writeFunction = &streamWrite;
	stream.flushFunction = &streamFlush;
	stream.closeFunction = &streamClose;
	stream.feedbackFunction = &streamFeedback;
	stream.keepaliveFunction = &streamKeepalive;
	stream.idleFunction = &streamIdle;

	/*
	 * Read possibly already existing file to initialize the start LSN from a
	 * previous run of our command.
	 */
	if (!streamCheckResumePosition(specs))
	{
		/* errors have already been logged */
		return false;
	}

	LogicalStreamContext context = { 0 };

	if (!stream_init_context(specs))
	{
		/* errors have already been logged */
		return false;
	}

	StreamContext *privateContext = &(specs->private);
	context.private = (void *) privateContext;

	/* on the raw path the start of the spool reports it, below */
	if (!privateContext->rawSpool &&
		!ld_store_read_last_commit_lsn(specs->sourceDB,
									   &privateContext->lastDurableCommitLSN))
	{
		return false;
	}
	privateContext->commitLSNInitialized = true;
	privateContext->committedWrittenLSN = specs->startpos;

	log_notice("Connecting to logical decoding replication stream");

	/* the raw path records its run after the spool open, in stream_init_timeline */
	if (!privateContext->rawSpool)
	{
		(void) pipeline_state_start(specs->sourceDB, "receive", specs->startpos);
	}

	/* before START_REPLICATION, so wal_sender_timeout does not run meanwhile */
	if (!privateContext->rawSpool && !ld_store_upgrade_outputdb(specs))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * In case of being disconnected or other transient errors, reconnect and
	 * continue streaming.
	 */
	bool retry = true;
	uint64_t retries = 0;
	uint64_t waterMarkLSN = InvalidXLogRecPtr;

	while (retry)
	{
		if (!stream_check_in_out(specs))
		{
			/* errors have already been logged */
			return false;
		}

		if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			log_error("Streaming process has been signaled to stop");
			return false;
		}

		if (!pgsql_init_stream(&stream,
							   specs->connStrings->logrep_pguri,
							   specs->paths.dir,
							   specs->slot.plugin,
							   specs->slot.slotName,
							   specs->startpos,
							   specs->endpos))
		{
			/* errors have already been logged */
			return false;
		}

		stream.pinValueOutput = stream_uses_raw_spool(specs);

		if (!pgsql_start_replication(&stream))
		{
			/* errors have already been logged */
			return false;
		}

		if (!stream_init_timeline(specs, &stream))
		{
			/* errors have already been logged */
			return false;
		}

		/* ignore errors, try again unless asked to stop */
		bool cleanExit = pgsql_stream_logical(&stream, &context);

		/* keepalives count as progress even when no batch committed them */
		uint64_t receivedLSN = context.tracking->written_lsn;

		if (!cleanExit)
		{
			/* the source sends a transaction without its COMMIT again in full */
			bool rolled = privateContext->rawSpool ?
						  spool_writer_rewind(&(privateContext->spool)) :
						  ld_store_output_rollback(specs->outputDB);

			if (!rolled)
			{
				return false;
			}

			/* run_end_lsn must not cover lost txns */
			privateContext->batchTxns = 0;
			context.tracking->written_lsn = privateContext->committedWrittenLSN;
		}

		/* a reconnect would only meet the same error again */
		if (privateContext->fatal)
		{
			if (privateContext->rawSpool)
			{
				spool_writer_close(&(privateContext->spool));
			}

			return false;
		}

		if ((cleanExit && context.endpos != InvalidXLogRecPtr) ||
			asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			retry = false;
		}

		if (cleanExit && context.endpos != InvalidXLogRecPtr)
		{
			log_info("Streamed up to write_lsn %X/%X, flush_lsn %X/%X, stopping: "
					 "endpos is %X/%X",
					 LSN_FORMAT_ARGS(context.tracking->written_lsn),
					 LSN_FORMAT_ARGS(context.tracking->flushed_lsn),
					 LSN_FORMAT_ARGS(context.endpos));
		}
		else if (cleanExit && context.endpos == InvalidXLogRecPtr)
		{
			log_info("Streamed up to write_lsn %X/%X, flush_lsn %X/%X, %s",
					 LSN_FORMAT_ARGS(context.tracking->written_lsn),
					 LSN_FORMAT_ARGS(context.tracking->flushed_lsn),
					 retry ? "reconnecting in 1s" : "stopping");
		}
		else if (retries > 0 && receivedLSN == waterMarkLSN)
		{
			log_warn("Streaming got interrupted at %X/%X, and did not make "
					 "any progress from previous attempt, stopping now",
					 LSN_FORMAT_ARGS(receivedLSN));

			return false;
		}
		else if (retry)
		{
			log_warn("Streaming got interrupted at %X/%X, reconnecting in 1s",
					 LSN_FORMAT_ARGS(receivedLSN));
		}
		else
		{
			log_warn("Streaming got interrupted at %X/%X",
					 LSN_FORMAT_ARGS(receivedLSN));
		}

		/* if we are going to retry, we need to rollback the last txn */
		context.onRetry = retry;

		/* sleep for one entire second before retrying */
		if (retry)
		{
			++retries;
			waterMarkLSN = receivedLSN;

			(void) pg_usleep(1 * 1000 * 1000); /* 1s */
		}
	}

	if (privateContext->rawSpool)
	{
		spool_writer_close(&(privateContext->spool));
	}

	return stream_record_receive_end(specs, context.tracking->written_lsn) ||
		   specs->shared == NULL;
}


/* A coordinated receive records only the endpos it actually signalled. */
bool
stream_record_receive_end(StreamSpecs *specs, uint64_t writtenLSN)
{
	StreamContext *stream = &specs->private;
	uint64_t endLSN = stream->endpos == InvalidXLogRecPtr ? writtenLSN : stream->endpos;

	if (specs->walWorker || specs->shared != NULL)
	{
		endLSN = stream->doneLSN;
	}

	return pipeline_state_end(specs->sourceDB, "receive", endLSN, true);
}


/*
 * Load the requested start position from the sentinel and source slot.
 * Retained spool accounting is separate: START_REPLICATION may resume at a
 * higher confirmed_flush_lsn than the requested position.
 */
bool
streamCheckResumePosition(StreamSpecs *specs)
{
	CopyDBSentinel sentinel = { 0 };

	if (!sentinel_get(specs->sourceDB, &sentinel))
	{
		/* errors have already been logged */
		return false;
	}

	if (specs->endpos == InvalidXLogRecPtr)
	{
		specs->endpos = sentinel.endpos;
	}
	else
	{
		if (sentinel.endpos != InvalidXLogRecPtr &&
			sentinel.endpos != specs->endpos)
		{
			log_warn("Sentinel endpos was %X/%X and is now updated to "
					 "--endpos option %X/%X",
					 LSN_FORMAT_ARGS(sentinel.endpos),
					 LSN_FORMAT_ARGS(specs->endpos));
		}

		if (!sentinel_update_endpos(specs->sourceDB, specs->endpos))
		{
			/* errors have already been logged */
			return false;
		}
	}

	if (specs->endpos != InvalidXLogRecPtr)
	{
		log_info("Streaming is setup to end at LSN %X/%X",
				 LSN_FORMAT_ARGS(specs->endpos));
	}

	if (sentinel.startpos != InvalidXLogRecPtr)
	{
		specs->startpos = sentinel.startpos;

		log_info("Resuming streaming at LSN %X/%X (sentinel startpos)",
				 LSN_FORMAT_ARGS(specs->startpos));
	}

	PGSQL src = { 0 };

	if (!pgsql_init(&src, specs->connStrings->source_pguri, PGSQL_CONN_SOURCE))
	{
		/* errors have already been logged */
		return false;
	}

	bool flush = false;
	uint64_t lsn = 0;

	/* without the version it reads restart_lsn, which is below the slot's */
	if (!pgsql_server_version(&src) ||
		!pgsql_replication_slot_exists(&src, specs->slot.slotName, &flush, &lsn))
	{
		/* errors have already been logged */
		return false;
	}

	/* the start of the raw spool never cuts it below this position */
	specs->confirmedFlushLSN = lsn;

	/* and keeps a leftover of segment cleanup only under this one (A49) */
	specs->storedW = sentinel.replay_lsn;

	int logLevel = lsn == specs->startpos ? LOG_NOTICE : LOG_INFO;

	log_level(logLevel,
			  "Replication slot \"%s\" current lsn is %X/%X",
			  specs->slot.slotName,
			  LSN_FORMAT_ARGS(lsn));

	/*
	 * Prefetch may have moved the slot ahead of sentinel.startpos without
	 * applying the received transactions. Those remain in the output spool.
	 */
	if (specs->startpos < lsn)
	{
		log_notice("Prefetch restart: sentinel.startpos %X/%X is behind "
				   "replication slot LSN %X/%X; clamping to slot LSN",
				   LSN_FORMAT_ARGS(specs->startpos),
				   LSN_FORMAT_ARGS(lsn));

		specs->startpos = lsn;
	}

	return true;
}


/* ponytail: fixed 50 ms ceiling on added apply latency while saturated */
#define STREAM_BATCH_MAX_AGE_MS 50

enum
{
	BATCH_IDLE, BATCH_AGE, BATCH_FLUSH, BATCH_ROTATE
};


/*
 * stream_commit_batch commits the open output.db batch.  Every receive-side
 * commit goes through here so the batch counters stay true.
 */
static bool
stream_commit_batch(LogicalStreamContext *context, int trigger)
{
	StreamContext *privateContext = (StreamContext *) context->private;

	if (privateContext->rawSpool)
	{
		/* a rotation needs the frames synced and their records written */
		if (!spool_writer_flush(&(privateContext->spool)) ||
			(spool_writer_rotate_due(&(privateContext->spool)) &&
			 !spool_writer_rotate(&(privateContext->spool))))
		{
			privateContext->fatal = true;
			return false;
		}
		if (privateContext->specs != NULL && privateContext->specs->shared != NULL)
		{
			shared_store(&privateContext->specs->shared->durableSeq,
						 privateContext->spool.nextSeq - 1);
		}
	}
	else if (!ld_store_output_commit(privateContext->outputDB))
	{
		return false;
	}

	if (privateContext->batchTxns > 0)
	{
		privateContext->batchCount[trigger]++;
		privateContext->batchTxnSum[trigger] += privateContext->batchTxns;
	}

	privateContext->batchTxns = 0;
	privateContext->committedWrittenLSN = context->tracking->written_lsn;

	return true;
}


/*
 * streamIdle is a callback function for our LogicalStreamClient, called when
 * the replication socket is drained: commit the transactions received so far.
 */
bool
streamIdle(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;

	if (privateContext->batchTxns == 0)
	{
		return true;
	}

	return stream_commit_batch(context, BATCH_IDLE);
}


/*
 * streamWriteSpool appends one message of the source to the raw spool, which
 * keeps the frames of a complete transaction that the spool does not hold yet.
 * The feedback and the keepalive rule read the positions it tracks here.
 */
static bool
streamWriteSpool(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;
	SpoolWriter *spool = &(privateContext->spool);
	SpoolTxnState state = spool->state;

	/* the type byte of the message, read as the writer of the spool reads it */
	char type = context->copyDataLen > SPOOL_XLOGDATA_HEADER_SIZE ?
				context->copyData[SPOOL_XLOGDATA_HEADER_SIZE] : 'O';

	if (!spool_writer_message(spool, context->copyData,
							  (uint32_t) context->copyDataLen))
	{
		/* a reconnect would meet the same error again */
		privateContext->fatal = true;
		return false;
	}

	/* update the LSN tracking that's reported in the feedback */
	if (context->cur_record_lsn != InvalidXLogRecPtr)
	{
		context->tracking->written_lsn = Max(context->tracking->written_lsn,
											 context->cur_record_lsn);
	}

	if (type == 'B')
	{
		privateContext->transactionInProgress = true;
		privateContext->currentXid = spool->txn.xid;
		privateContext->beginFinalLSN = spool->txn.finalLSN;
	}
	else if (type == 'C')
	{
		/*
		 * The batch commits later (idle, age, flush, rotate).  Raise
		 * lastDurableCommitLSN now: the keepalive guard needs it ahead.  An
		 * empty transaction and one that the spool holds already leave no
		 * frame, and count as no commit.
		 */
		if (state == SPOOL_TXN_OPEN)
		{
			privateContext->lastDurableCommitLSN =
				Max(privateContext->lastDurableCommitLSN,
					context->cur_record_lsn);

			if (privateContext->batchTxns++ == 0)
			{
				privateContext->batchStart = feGetCurrentTimestamp();
			}
		}

		privateContext->transactionInProgress = false;
		privateContext->currentXid = 0;

		if (spool_writer_rotate_due(spool))
		{
			return stream_commit_batch(context, BATCH_ROTATE);
		}
	}

	/* the socket may never drain under load: cap the batch age */
	if (privateContext->batchTxns > 0 &&
		feTimestampDifferenceExceeds(privateContext->batchStart,
									 feGetCurrentTimestamp(),
									 STREAM_BATCH_MAX_AGE_MS))
	{
		return stream_commit_batch(context, BATCH_AGE);
	}

	return true;
}


/*
 * streamWrite is a callback function for our LogicalStreamClient.
 *
 * This function is called for each message received in pgsql_stream_logical.
 * It records the logical message to file. The message is expected to be in
 * JSON format, from the wal2json logical decoder.
 */
bool
streamWrite(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;
	LogicalMessageMetadata *metadata = &(privateContext->metadata);
	DatabaseCatalog *replayDB = privateContext->outputDB;

	if (privateContext->rawSpool)
	{
		return streamWriteSpool(context);
	}

	if (!prepareMessageMetadataFromContext(context))
	{
		log_error("Failed to prepare Logical Message Metadata from context, "
				  "see above for details");
		return false;
	}

	if (metadata->filterOut)
	{
		/* message has already been logged */
		return true;
	}

	/* update the LSN tracking that's reported in the feedback */
	context->tracking->written_lsn = context->cur_record_lsn;

	/* write the actual JSON message to file, unless instructed not to */
	if (!metadata->skipping)
	{
		if (context->onRetry)
		{
			/*
			 * Keep durable partial rows: prefetch may have acknowledged them.
			 * INSERT OR REPLACE handles any messages the slot sends again.
			 */
			context->onRetry = false;
		}

		if (!ld_store_output_begin(replayDB))
		{
			return false;
		}

		/* insert the message to our current SQLite logical decoding file */
		if (privateContext->plugin == STREAM_PLUGIN_PGOUTPUT)
		{
			if (!ld_store_insert_pgoutput_message(replayDB, metadata,
												  &privateContext->pgoutputMsg))
			{
				/* errors have already been logged */
				return false;
			}
			free_pgoutput_message(&privateContext->pgoutputMsg);
		}
		else
		{
			if (!ld_store_insert_message(replayDB, metadata))
			{
				/* errors have already been logged */
				return false;
			}
		}
	}

	if (metadata->xid > 0)
	{
		log_debug("Received action %c for XID %u at LSN %X/%X",
				  metadata->action,
				  metadata->xid,
				  LSN_FORMAT_ARGS(metadata->lsn));
	}
	else
	{
		log_debug("Received action %c at LSN %X/%X",
				  metadata->action,
				  LSN_FORMAT_ARGS(metadata->lsn));
	}

	/*
	 * Maintain the transaction progress based on the BEGIN and COMMIT messages
	 * received from replication slot.
	 */
	if (metadata->action == STREAM_ACTION_BEGIN)
	{
		privateContext->transactionInProgress = true;

		/*
		 * Track the current transaction XID so that ROLLBACK internal messages
		 * inserted by streamCloseFile carry the correct xid regardless of plugin.
		 * test_decoding sets currentXid in its own parser but wal2json does not;
		 * updating here covers both paths uniformly.
		 */
		if (metadata->xid > 0)
		{
			privateContext->currentXid = metadata->xid;
		}
	}
	else if (metadata->action == STREAM_ACTION_COMMIT)
	{
		/*
		 * The batch commits later (idle, age, flush, rotate).  Raise
		 * lastDurableCommitLSN now: the keepalive guard needs it ahead.
		 */
		if (!metadata->skipping)
		{
			privateContext->lastDurableCommitLSN =
				Max(privateContext->lastDurableCommitLSN, metadata->lsn);

			if (privateContext->batchTxns++ == 0)
			{
				privateContext->batchStart = feGetCurrentTimestamp();
			}
		}

		privateContext->transactionInProgress = false;
		privateContext->currentXid = 0;

		/*
		 * Size-based outputDB rotation: after every committed transaction,
		 * check whether the output.db file has grown past the configured
		 * threshold.  Rotation only happens at transaction boundaries so that
		 * no transaction is ever split across two files.
		 *
		 * privateContext->specs is a back-pointer to the owning StreamSpecs.
		 */
		StreamSpecs *specs = privateContext->specs;

		if (specs != NULL && specs->maxReplayDBSize > 0 &&
			specs->outputDB != NULL &&
			!IS_EMPTY_STRING_BUFFER(specs->outputDB->dbfile))
		{
			struct stat st = { 0 };

			if (stat(specs->outputDB->dbfile, &st) == 0 &&
				(uint64_t) st.st_size >= specs->maxReplayDBSize)
			{
				log_info("outputDB \"%s\" reached %lld bytes "
						 "(threshold %llu bytes), rotating",
						 specs->outputDB->dbfile,
						 (long long) st.st_size,
						 (unsigned long long) specs->maxReplayDBSize);

				if (!stream_commit_batch(context, BATCH_ROTATE) ||
					!ld_store_rotate_outputdb(specs,
											  context->cur_record_lsn))
				{
					/* errors have already been logged */
					return false;
				}

				/*
				 * Keep privateContext->outputDB in sync with specs->outputDB
				 * so subsequent streamWrite calls write to the new file.
				 */
				privateContext->outputDB = specs->outputDB;
			}
		}
	}

	/*
	 * We are not expecting STREAM_ACTION_ROLLBACK here. It's a custom
	 * message we write directly to the "latest" file using
	 * stream_write_internal_message to abort the last incomplete transaction.
	 */
	else if (metadata->action == STREAM_ACTION_ROLLBACK)
	{
		log_error("BUG: STREAM_ACTION_ROLLBACK is not expected here");
		return false;
	}

	/* the socket may never drain under load: cap the batch age */
	if (privateContext->batchTxns > 0 &&
		feTimestampDifferenceExceeds(privateContext->batchStart,
									 feGetCurrentTimestamp(),
									 STREAM_BATCH_MAX_AGE_MS))
	{
		return stream_commit_batch(context, BATCH_AGE);
	}

	return true;
}


/*
 * streamRotate decides if the received message should be appended to the
 * already opened file or to a new file, and then opens that file and takes
 * care of preparing the new file descriptor.
 *
 * A "latest" symbolic link is also maintained.
 */
bool
streamRotateFile(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;

	/* get the segment number from the current_record_lsn */
	XLogSegNo segno;
	char wal[MAXPGPATH] = { 0 };
	char walFileName[MAXPGPATH] = { 0 };

	/* skip LSN 0/0 at the start of streaming */
	if (context->cur_record_lsn == InvalidXLogRecPtr)
	{
		return true;
	}

	/*
	 * Determine the LSN to calculate walFileName in which to write the current
	 * message.
	 *
	 * This walFileName calculation later ensures safe transaction formation in
	 * the transform/apply process by always appending messages here to the
	 * latest file and preventing rotation to earlier files.
	 *
	 * In most cases, jsonFileLSN should be the same as cur_record_lsn. However,
	 * occasionally, current messages may have LSNs lower than the previous
	 * ones. This can occur due to concurrent transactions with interleaved
	 * LSNs. Since the logical decoding protocol sends the complete transaction
	 * at commit time, the LSNs for messages within one transaction could be
	 * lower than those of the previously streamed transactions. In such cases,
	 * we use maximum LSN of the messages written so far to the disk in order to
	 * write to the current file.
	 *
	 * Here is a oversimplified visualization of three concurrent transactions.
	 * In this scenario, we receive complete transactions in the order txn-1 ->
	 * txn-3 -> txn-2, based on their COMMIT order. When we start with
	 * maxWrittenLSN as LSN AB..00, the first message of txn-1 (A9..01) and the
	 * remaining messages for this transaction will be written to AB.json file.
	 * As we continue, the maxWrittenLSN becomes AB..01, so the next transaction
	 * (txn-3) has its first message with LSN AA..02, which is less than
	 * maxWrittenLSN, so we continue writing to AB..01. This process continues
	 * for txn-2 and subsequent txns.
	 *
	 *      +----------+----------+----------+
	 *      |  txn-1   |  txn-2   | txn-3    |
	 *   |  +--------------------------------+
	 *   |  | B A9..01 |          |          |
	 *   |  |          | B A9..02 |          |
	 *   |  |          |          |          |
	 *   |  | ---SWITCH WAL from A9 to AA--- |
	 *   |  |          |          |          |
	 *   |  | I AA..01 |          |          |
	 *   |  |          |          | B AA..02 |
	 *   |  |          |          | I AA..03 |
	 * TIME |          | I AA..04 |          |
	 *   |  |          |          +          |
	 *   |  | ---SWITCH WAL from AA to AB--- |
	 *   |  |          |          |          |
	 *   |  | I AB..00 |          |          |
	 *   |  | C AB..01 |          |          |
	 *   v  |          |          | C AB..02 |
	 *      |          | I AB..03 |          |
	 *      |          | C AB..04 |          |
	 *      +----------+----------+----------+
	 */
	uint64_t jsonFileLSN;

	/*
	 * jsonFileLSN is greater of the max LSN of messages written so far and the
	 * current record.
	 */
	if (privateContext->maxWrittenLSN != InvalidXLogRecPtr)
	{
		/* cur_record_lsn leads to current file, skipping rotation, or to a new file */
		if (privateContext->maxWrittenLSN <= context->cur_record_lsn)
		{
			jsonFileLSN = context->cur_record_lsn;
		}

		/* maxWrittenLSN always points to the current file and skips rotation */
		else
		{
			jsonFileLSN = privateContext->maxWrittenLSN;
		}
	}
	else
	{
		jsonFileLSN = context->cur_record_lsn;
	}

	/* compute the WAL filename that would host the current message */
	XLByteToSeg(jsonFileLSN, segno, privateContext->WalSegSz);
	XLogFileName(wal, context->timeline, segno, privateContext->WalSegSz);

	/*
	 * In the SQLite pipeline, the WAL segment name is used only to detect
	 * epoch boundaries (when to write a SWITCH message and notify the
	 * transform service).  We no longer open .json files on disk.
	 */
	sformat(walFileName, sizeof(walFileName), "%s/%s",
			privateContext->paths.dir,
			wal);

	/* in most cases, the WAL segment is still the same */
	if (streq(privateContext->walFileName, walFileName))
	{
		return true;
	}

	/*
	 * The WAL segment boundary changed.  In the SQLite pipeline there is a
	 * single output table that spans all WAL segments — no per-segment file
	 * rotation is performed and no SWITCH marker is needed.  We only call
	 * streamCloseFile() to flush any in-progress state for the current segment
	 * before continuing with the next one.
	 */
	if (!IS_EMPTY_STRING_BUFFER(privateContext->walFileName))
	{
		bool time_to_abort = false;

		if (!streamCloseFile(context, time_to_abort))
		{
			/* errors have already been logged */
			return false;
		}
	}

	strlcpy(privateContext->walFileName, walFileName, MAXPGPATH);

	/* the jsonFileLSN is the firstLSN for this epoch */
	privateContext->firstLSN = jsonFileLSN;

	log_info("Now streaming changes for WAL segment \"%s\"", wal);

	return true;
}


/*
 * streamCloseFile closes the current file where the stream messages are
 * written to. It's called from either streamWrite or streamClose logical
 * stream client callback functions.
 */
bool
streamCloseFile(LogicalStreamContext *context, bool time_to_abort)
{
	StreamContext *privateContext = (StreamContext *) context->private;
	DatabaseCatalog *replayDB = privateContext->outputDB;

	/*
	 * Before closing the JSON file, when we have reached endpos add a pgcopydb
	 * 'E' message to signal transform and replay processes to skip replaying
	 * the possibly opened transaction for now.
	 *
	 * Note that as the user can edit the endpos and restart pgcopydb, we neex
	 * to be able to stop replay because of endpos and still skip replaying a
	 * partial transaction.
	 */
	log_notice("streamCloseFile: time_to_abort=%d, endpos=%X/%X, cur_record_lsn=%X/%X, "
			   "privateContext->endpos=%X/%X, replayDB=%p",
			   time_to_abort,
			   LSN_FORMAT_ARGS(privateContext->endpos),
			   LSN_FORMAT_ARGS(context->cur_record_lsn),
			   LSN_FORMAT_ARGS(privateContext->endpos),
			   replayDB);

	/*
	 * The flush on the way out re-reads endpos. One raised to or past the
	 * unwritten stop record must not claim records receive never got.
	 */
	if (time_to_abort &&
		privateContext->endpos != InvalidXLogRecPtr &&
		(privateContext->endpos <= context->cur_record_lsn ||
		 privateContext->endpos < context->stopRecordLSN))
	{
		StreamSpecs *specs = privateContext->specs;
		uint64_t done_lsn = Max(context->cur_record_lsn, privateContext->endpos);
		uint64_t confirm_lsn = InvalidXLogRecPtr;

		/* A coordinated finish needs the exact endpos and its safe confirm LSN. */
		bool parallel = privateContext->rawSpool &&
						specs != NULL && specs->shared != NULL;
		if (specs != NULL && (specs->walWorker || parallel))
		{
			done_lsn =
				asked_to_stop || asked_to_stop_fast || asked_to_quit
				? InvalidXLogRecPtr
				: privateContext->endpos;
			confirm_lsn = done_lsn;
			privateContext->doneLSN = done_lsn;

			/* a slot confirmed past where a COMMIT record starts skips it */
			if (privateContext->transactionInProgress &&
				privateContext->beginFinalLSN < confirm_lsn)
			{
				confirm_lsn = privateContext->beginFinalLSN;

				log_info("Endpos %X/%X lies inside the COMMIT record of xid %u "
						 "at %X/%X: replication slot \"%s\" and origin \"%s\" "
						 "move no further",
						 LSN_FORMAT_ARGS(done_lsn),
						 privateContext->currentXid,
						 LSN_FORMAT_ARGS(confirm_lsn),
						 specs->slot.slotName,
						 specs->origin);
			}
		}

		if (parallel)
		{
			/* A reader that sees done must also see the matching confirm LSN. */
			shared_store(&specs->shared->confirmLSN, confirm_lsn);
			shared_store(&specs->shared->doneLSN, done_lsn);
		}

		log_info("streamCloseFile: receive done at %X/%X, signalling transform",
				 LSN_FORMAT_ARGS(done_lsn));

		/*
		 * Out-of-band lifecycle signal: write the final LSN to pipe_rt[1]
		 * then close it.  Transform is select()-ing on pipe_rt[0] and will
		 * wake up immediately, read the LSN, and drain the output table up
		 * to that point before exiting.  This replaces the old in-band
		 * ENDPOS signal that used to be inserted into the SQLite output table.
		 */
		if (specs != NULL)
		{
			(void) stream_signal_upstream_done(specs, done_lsn, confirm_lsn);
		}
	}
	else if (!time_to_abort)
	{
		log_debug("streamCloseFile: SKIPPED (time_to_abort=false)");
	}
	else if (privateContext->endpos == InvalidXLogRecPtr)
	{
		log_debug("streamCloseFile: SKIPPED (endpos=InvalidXLogRecPtr)");
	}
	else
	{
		log_debug("streamCloseFile: SKIPPED (endpos %X/%X > cur_record_lsn %X/%X)",
				  LSN_FORMAT_ARGS(privateContext->endpos),
				  LSN_FORMAT_ARGS(context->cur_record_lsn));
	}

	/*
	 * Preserve partial output rows on abort; acknowledged prefetch data may
	 * not be redelivered by the source slot.
	 */

	log_debug("streamCloseFile: WAL epoch boundary at LSN %X/%X",
			  LSN_FORMAT_ARGS(context->cur_record_lsn));

	return true;
}


/*
 * streamFlush is a callback function for our LogicalStreamClient.
 *
 * Commit the SQLite batch before publishing its LSN to the source.
 */
bool
streamFlush(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;

	log_debug("streamFlush: written %X/%X cur %X/%X",
			  LSN_FORMAT_ARGS(context->tracking->written_lsn),
			  LSN_FORMAT_ARGS(context->cur_record_lsn));

	if (context->tracking->flushed_lsn < context->tracking->written_lsn)
	{
		/*
		 * When it's time to flush, inject a KEEPALIVE message to make sure we
		 * mark the progress made in terms of LSN. Since we skip empty
		 * transactions, we might be missing the last progress at endpos time
		 * without this.
		 */
		if (!streamKeepalive(context))
		{
			/* errors have already been logged */
			return false;
		}
	}

	/* A repeated LSN can still leave an open keepalive transaction. */
	if (!stream_commit_batch(context, BATCH_FLUSH))
	{
		return false;
	}

	uint64_t *n = privateContext->batchCount;
	uint64_t *t = privateContext->batchTxnSum;

	if (n[0] + n[1] + n[2] + n[3] > 0)
	{
		log_info("Receive group commit batches/txns: idle %llu/%llu, "
				 "age %llu/%llu, flush %llu/%llu, rotate %llu/%llu",
				 (unsigned long long) n[0], (unsigned long long) t[0],
				 (unsigned long long) n[1], (unsigned long long) t[1],
				 (unsigned long long) n[2], (unsigned long long) t[2],
				 (unsigned long long) n[3], (unsigned long long) t[3]);

		memset(n, 0, sizeof(privateContext->batchCount));
		memset(t, 0, sizeof(privateContext->batchTxnSum));
	}

	if (context->tracking->flushed_lsn < context->tracking->written_lsn)
	{
		context->tracking->flushed_lsn = context->tracking->written_lsn;

		log_debug("Flushed up to %X/%X",
				  LSN_FORMAT_ARGS(context->tracking->flushed_lsn));
	}

	/* at flush time also update our internal sentinel tracking */
	if (!stream_sync_sentinel(context))
	{
		/* errors have already been logged */
		return false;
	}
	return true;
}


/*
 * streamKeepalive is a callback function for our LogicalStreamClient.
 *
 * This function is called when receiving a logical decoding keepalive packet.
 */
bool
streamKeepalive(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;
	DatabaseCatalog *replayDB = privateContext->outputDB;

	/* skip LSN 0/0 at the start of streaming */
	if (context->cur_record_lsn == InvalidXLogRecPtr)
	{
		return true;
	}

	/* we might have to rotate to the next on-disk file */
	if (!streamRotateFile(context))
	{
		/* errors have already been logged */
		return false;
	}

	/* register progress made through receiving keepalive messages */
	if (privateContext->rawSpool ||
		(replayDB != NULL && replayDB->db != NULL))
	{
		/*
		 * Use context->sendTime when available (from a real server keepalive
		 * packet). For synthetic keepalive messages (generated during flush or
		 * empty transaction skipping), sendTime may be 0, so fall back to the
		 * current local timestamp to ensure the KEEPALIVE always has a valid
		 * timestamp for the apply process.
		 */
		TimestampTz keepaliveTime = context->sendTime;

		if (keepaliveTime == 0)
		{
			keepaliveTime = feGetCurrentTimestamp();
		}

		if (privateContext->rawSpool)
		{
			char marker[SPOOL_KEEPALIVE_SIZE];

			spool_keepalive_encode(marker, context->cur_record_lsn,
								   (uint64_t) keepaliveTime);

			if (!spool_writer_message(&(privateContext->spool), marker,
									  sizeof(marker)))
			{
				/* a reconnect would meet the same error again */
				privateContext->fatal = true;
				return false;
			}

			log_trace("Appended a KEEPALIVE marker for lsn %X/%X",
					  LSN_FORMAT_ARGS(context->cur_record_lsn));
		}
		else
		{
			InternalMessage keepalive = {
				.action = STREAM_ACTION_KEEPALIVE,
				.lsn = context->cur_record_lsn,
				.time = keepaliveTime
			};

			if (!ld_store_output_begin(replayDB))
			{
				return false;
			}

			if (!ld_store_insert_internal_message(replayDB, &keepalive))
			{
				/* errors have already been logged */
				return false;
			}

			log_trace("Inserted action KEEPALIVE for lsn %X/%X @%s",
					  LSN_FORMAT_ARGS(keepalive.lsn),
					  keepalive.timeStr);
		}

		/* update the LSN tracking that's reported in the feedback */
		context->tracking->written_lsn = context->cur_record_lsn;

		/* time to update our lastWriteTime mark */
		privateContext->lastWriteTime = time(NULL);

		/* update the tracking for maximum LSN of messages written to disk so far */
		if (privateContext->maxWrittenLSN < context->cur_record_lsn)
		{
			privateContext->maxWrittenLSN = context->cur_record_lsn;
		}
	}

	return true;
}


/*
 * streamClose is a callback function for our LogicalStreamClient.
 *
 * This function is called when it's time to close the currently opened file
 * before quitting. On the way out, a call to streamFlush is included.
 */
bool
streamClose(LogicalStreamContext *context)
{
	StreamContext *privateContext = context->private;
	uint64_t previousEndpos = privateContext->endpos;
	if (!streamFlush(context))
	{
		/* errors have already been logged */
		return false;
	}

	bool time_to_abort = true;

	if (!streamCloseFile(context, time_to_abort))
	{
		/* errors have already been logged */
		return false;
	}

	/* A final flush can discover an endpos beyond the unwritten stop record. */
	StreamSpecs *specs = privateContext->specs;
	if (specs != NULL && specs->shared != NULL &&
		previousEndpos != privateContext->endpos &&
		privateContext->doneLSN == InvalidXLogRecPtr &&
		get_current_signal(0) == 0)
	{
		shared_store(&specs->shared->receiveSuperseded, 1);
	}

	return true;
}


/*
 * streamFeedback is a callback function for our LogicalStreamClient.
 *
 * This function is called when it's time to send feedback to the source
 * Postgres instance, include write_lsn, flush_lsn, and replay_lsn. Once in a
 * while we fetch the replay_lsn from the pgcopydb sentinel table and sync with
 * the current progress.
 */
bool
streamFeedback(LogicalStreamContext *context)
{
	int feedbackInterval = 1 * 1000; /* 1s */

	if (!context->forceFeedback)
	{
		if (!feTimestampDifferenceExceeds(context->lastFeedbackSync,
										  context->now,
										  feedbackInterval))
		{
			return true;
		}
	}

	if (!stream_sync_sentinel(context))
	{
		/* errors have already been logged */
		return false;
	}

	/* mark that we just did a feedback sync */
	context->lastFeedbackSync = context->now;

	return true;
}


/*
 * stream_sync_sentinel syncs the sentinel values in our internal catalogs with
 * the current streaming protocol values.
 */
bool
stream_sync_sentinel(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;
	CopyDBSentinel sentinel = { 0 };
	StreamSpecs *specs = privateContext->specs;
	if (specs != NULL && specs->shared != NULL && !stream_check_in_out(specs))
	{
		return false;
	}

	if (!sentinel_sync_recv(privateContext->sourceDB,
							context->tracking->written_lsn,
							context->tracking->flushed_lsn,
							&sentinel))
	{
		log_error("Failed to update sentinel at stream flush time, "
				  "see above for details");
		return false;
	}

	/*
	 * Update the main LogicalStreamClient parts, API with the lower-level
	 * logical decoding client.
	 */
	privateContext->apply = sentinel.apply;
	privateContext->endpos = sentinel.endpos;
	privateContext->startpos = sentinel.startpos;

	if (context->endpos != sentinel.endpos)
	{
		log_debug("stream_sync_sentinel: updating endpos to %X/%X",
				  LSN_FORMAT_ARGS(sentinel.endpos));
	}

	context->endpos = sentinel.endpos;

	/*
	 * A primary keepalive can cover WAL with no replicated changes, but only
	 * after apply has durably caught up with every stored COMMIT. Raw spool
	 * flush progress can be ahead of the target, especially during prefetch.
	 */
	if (sentinel.replay_lsn != InvalidXLogRecPtr)
	{
		privateContext->feedbackLSN =
			Max(privateContext->feedbackLSN, sentinel.replay_lsn);

		if (privateContext->commitLSNInitialized &&
			privateContext->lastDurableCommitLSN <= sentinel.replay_lsn &&
			!privateContext->transactionInProgress &&
			context->endpos == InvalidXLogRecPtr &&
			context->serverKeepaliveLSN != InvalidXLogRecPtr)
		{
			privateContext->feedbackLSN =
				Max(privateContext->feedbackLSN, context->serverKeepaliveLSN);
		}
	}

	context->tracking->applied_lsn = privateContext->feedbackLSN;
	if (specs != NULL && specs->shared != NULL &&
		!shared_load(&specs->shared->go) &&
		!shared_load(&specs->shared->prefetchFeedback))
	{
		/* A held first checkpoint cannot authorize new slot feedback. */
		context->tracking->flushed_lsn = specs->confirmedFlushLSN;
	}
	else if (privateContext->feedbackLSN != InvalidXLogRecPtr)
	{
		context->tracking->flushed_lsn = privateContext->feedbackLSN;
	}

	log_debug("stream_sync_sentinel: "
			  "write_lsn %X/%X flush_lsn %X/%X apply_lsn %X/%X "
			  "startpos %X/%X endpos %X/%X apply %s",
			  LSN_FORMAT_ARGS(context->tracking->written_lsn),
			  LSN_FORMAT_ARGS(context->tracking->flushed_lsn),
			  LSN_FORMAT_ARGS(context->tracking->applied_lsn),
			  LSN_FORMAT_ARGS(privateContext->startpos),
			  LSN_FORMAT_ARGS(privateContext->endpos),
			  privateContext->apply ? "enabled" : "disabled");

	return true;
}


/*
 * prepareMessageMetadataFromContext prepares the Logical Message Metadata from
 * the fields grabbbed in the logical streaming protocol.
 *
 * See XLogData (B) protocol message description at:
 *
 * https://www.postgresql.org/docs/current/protocol-replication.html
 */
bool
prepareMessageMetadataFromContext(LogicalStreamContext *context)
{
	StreamContext *privateContext = (StreamContext *) context->private;

	LogicalMessageMetadata *metadata = &(privateContext->metadata);
	LogicalMessageMetadata *previous = &(privateContext->previous);

	/* ensure we have a new all-zero metadata structure for the new message */
	(void) memset(metadata, 0, sizeof(LogicalMessageMetadata));

	/* add the server start LSN to the LogicalMessageMetadata */
	metadata->lsn = context->cur_record_lsn;

	/* add the server sendTime to the LogicalMessageMetadata */
	if (!pgsql_timestamptz_to_string(context->sendTime,
									 metadata->timestamp,
									 sizeof(metadata->timestamp)))
	{
		log_error("Failed to format server send time %lld to time string",
				  (long long) context->sendTime);
		return false;
	}

	/* now parse metadata found in the output_plugin data buffer itself */
	if (!parseMessageActionAndXid(context))
	{
		log_error("Failed to parse header from logical decoding message: %s",
				  context->buffer);
		return false;
	}

	/*
	 * Every tuple of a multi-insert WAL record decodes at the same LSN, so
	 * output rows are keyed on seq too.  A send always starts at BEGIN, so a
	 * re-sent change gets the same seq again and replaces its row.
	 */
	switch (metadata->action)
	{
		case STREAM_ACTION_BEGIN:
		{
			privateContext->changeSeq = 0;
			break;
		}

		case STREAM_ACTION_INSERT:
		case STREAM_ACTION_UPDATE:
		case STREAM_ACTION_DELETE:
		case STREAM_ACTION_TRUNCATE:
		{
			metadata->seq = ++privateContext->changeSeq;
			break;
		}

		default:
		{
			break;
		}
	}

	/* in case of filtering, early exit */
	if (metadata->filterOut)
	{
		return true;
	}

	if (!prepareMessageJSONbuffer(context))
	{
		log_error("Failed to prepare a JSON buffer from "
				  "logical decoding context buffer: %s, "
				  "see above for details",
				  context->buffer);
		return false;
	}

	/*
	 * Skip empty transactions, except every once in a while in order to
	 * continue tracking LSN progress in our replay system.
	 */
	uint64_t now = time(NULL);
	uint64_t elapsed = now - privateContext->lastWriteTime;

	metadata->recvTime = now;

	/* BEGIN message: always wait to see if next message is a COMMIT */
	if (metadata->action == STREAM_ACTION_BEGIN)
	{
		metadata->skipping = true;
	}

	/* COMMIT message and previous one is a BEGIN */
	else if (previous->action == STREAM_ACTION_BEGIN &&
			 metadata->action == STREAM_ACTION_COMMIT)
	{
		metadata->skipping = true;

		/* add a synthetic KEEPALIVE message once in a while */
		if (STREAM_EMPTY_TX_TIMEOUT <= elapsed)
		{
			if (!streamKeepalive(context))
			{
				/* errors have already been logged */
				return false;
			}
		}
	}

	/*
	 * NOT a COMMIT message and previous one is a BEGIN
	 *
	 * It probably means the transaction is an INSERT/UPDATE/DELETE/TRUNCATE or
	 * maybe even a SWITCH or something. In any case we want to now write the
	 * previous BEGIN message out in the JSON stream.
	 */
	else if (previous->action == STREAM_ACTION_BEGIN &&
			 metadata->action != STREAM_ACTION_COMMIT)
	{
		previous->skipping = false;
		metadata->skipping = false;

		/*
		 * pgoutput sends 0/0 as the BEGIN header of a transaction with a
		 * replication origin: such BEGINs share one output.db key, and apply
		 * reads 0 as no row. The first change has what a plain BEGIN has on 15+.
		 */
		if (previous->lsn == InvalidXLogRecPtr)
		{
			previous->lsn = metadata->lsn;
		}

		/* This BEGIN is written before streamWrite inserts the current message. */
		if (!ld_store_output_begin(privateContext->outputDB))
		{
			return false;
		}

		if (!ld_store_insert_message(privateContext->outputDB, previous))
		{
			/* errors have already been logged */
			return false;
		}
	}

	/*
	 * Any other case: current message is not a BEGIN, previous message is not
	 * a BEGIN either.
	 *
	 * We don't need to keep track of the previous message anymore, and we need
	 * to prepare for the next iteration by copying the current message
	 * wholesale into the previous location.
	 */
	*previous = *metadata;

	return true;
}


/*
 * parseMessageXid retrieves the XID from the logical replication message found
 * in the buffer. It might be a buffer formatted by any supported output
 * plugin, at the moment either wal2json or test_decoding.
 *
 * Not all messages are supposed to have the XID information.
 */
bool
parseMessageActionAndXid(LogicalStreamContext *context)
{
	switch (context->plugin)
	{
		case STREAM_PLUGIN_TEST_DECODING:
		{
			return parseTestDecodingMessageActionAndXid(context);
		}

		case STREAM_PLUGIN_WAL2JSON:
		{
			return parseWal2jsonMessageActionAndXid(context);
		}

		case STREAM_PLUGIN_PGOUTPUT:
		{
			return parsePgoutputMessageActionAndXid(context);
		}

		default:
		{
			log_error("BUG in parseMessageActionAndXid: unknown plugin %d",
					  context->plugin);
			return false;
		}
	}

	return true;
}


/*
 * prepareMessageJSONbuffer prepares a buffer in the JSON format from the raw
 * message sent by the logical decoding buffer.
 */
bool
prepareMessageJSONbuffer(LogicalStreamContext *context)
{
	switch (context->plugin)
	{
		case STREAM_PLUGIN_TEST_DECODING:
		{
			return prepareTestDecodingMessage(context);
		}

		case STREAM_PLUGIN_WAL2JSON:
		{
			return prepareWal2jsonMessage(context);
		}

		case STREAM_PLUGIN_PGOUTPUT:
		{
			return preparePgoutputMessage(context);
		}

		default:
		{
			log_error("BUG in prepareMessageJSONbuffer: unknown plugin %d",
					  context->plugin);
			return NULL;
		}
	}

	/* keep compiler happy */
	return NULL;
}


/*
 * parseMessageMetadata parses just the metadata of the JSON replication
 * message we got from wal2json.
 */
bool
parseMessageMetadata(LogicalMessageMetadata *metadata,
					 const char *buffer,
					 JSON_Value *json,
					 bool skipAction)
{
	JSON_Object *jsobj = json_value_get_object(json);

	if (json_type(json) != JSONObject)
	{
		log_error("Failed to parse JSON message: %s", buffer);
		return false;
	}

	if (!skipAction)
	{
		/* action is one of "B", "C", "I", "U", "D", "T", "X" */
		char *action = (char *) json_object_get_string(jsobj, "action");

		if (action == NULL || strlen(action) != 1)
		{
			log_error("Failed to parse action \"%s\" in JSON message: %s",
					  action ? "NULL" : action,
					  buffer);
			return false;
		}

		metadata->action = StreamActionFromChar(action[0]);

		if (metadata->action == STREAM_ACTION_UNKNOWN)
		{
			/* errors have already been logged */
			return false;
		}

		/* message entries {action: "M"} do not have xid, lsn fields */
		if (metadata->action == STREAM_ACTION_MESSAGE)
		{
			log_debug("Skipping message: %s", buffer);
			return true;
		}
	}

	if (json_object_has_value_of_type(jsobj, "xid", JSONString))
	{
		const char *xid = json_object_get_string(jsobj, "xid");

		if (!stringToUInt32(xid, &(metadata->xid)))
		{
			log_error("Failed to parse XID \"%s\" in message: %s", xid, buffer);
			return false;
		}
	}
	else if (json_object_has_value_of_type(jsobj, "xid", JSONNumber))
	{
		double xid = json_object_get_number(jsobj, "xid");
		metadata->xid = (uint32_t) xid;
	}
	else
	{
		if (!skipAction &&
			(metadata->action == STREAM_ACTION_BEGIN ||
			 metadata->action == STREAM_ACTION_COMMIT))
		{
			log_error("Failed to parse XID for action %c in JSON message: %s",
					  metadata->action,
					  buffer);
			return false;
		}
	}

	if (json_object_has_value(jsobj, "lsn"))
	{
		char *lsn = (char *) json_object_get_string(jsobj, "lsn");

		if (lsn != NULL)
		{
			if (!parseLSN(lsn, &(metadata->lsn)))
			{
				log_error("Failed to parse LSN \"%s\"", lsn);
				return false;
			}
		}
	}

	if (json_object_has_value(jsobj, "commit_lsn"))
	{
		char *txnCommitLSN = (char *) json_object_get_string(jsobj, "commit_lsn");

		if (txnCommitLSN != NULL)
		{
			if (!parseLSN(txnCommitLSN, &(metadata->txnCommitLSN)))
			{
				log_error("Failed to parse LSN \"%s\"", txnCommitLSN);
				return false;
			}
		}
	}

	if (!skipAction &&
		metadata->lsn == InvalidXLogRecPtr &&
		(metadata->action == STREAM_ACTION_BEGIN ||
		 metadata->action == STREAM_ACTION_COMMIT))
	{
		log_error("Failed to parse LSN for action %c in message: %s",
				  metadata->action,
				  buffer);
		return false;
	}

	if (json_object_has_value(jsobj, "timestamp"))
	{
		char *timestamp = (char *) json_object_get_string(jsobj, "timestamp");

		if (timestamp != NULL)
		{
			size_t n = sizeof(metadata->timestamp);

			if (strlcpy(metadata->timestamp, timestamp, n) >= n)
			{
				log_error("Failed to parse JSON message timestamp value \"%s\" "
						  "which is %zu bytes long, "
						  "pgcopydb only support timestamps up to %zu bytes",
						  timestamp,
						  strlen(timestamp),
						  sizeof(metadata->timestamp));
				return false;
			}
		}
	}

	return true;
}


/*
 * buildReplicationURI builds a connection string that includes
 * replication=database from the connection string that's passed as input.
 */
bool
buildReplicationURI(const char *pguri, char **repl_pguri)
{
	URIParams params = { 0 };
	bool checkForCompleteURI = false;

	KeyVal replicationParams = {
		.count = 1,
		.keywords = { "replication" },
		.values = { "database" }
	};

	/* if replication is already found, we override it to value "1" */
	if (!parse_pguri_info_key_vals(pguri,
								   &connStringDefaults,
								   &replicationParams,
								   &params,
								   checkForCompleteURI))
	{
		/* errors have already been logged */
		return false;
	}

	if (!buildPostgresURIfromPieces(&params, repl_pguri))
	{
		log_error("Failed to produce the replication connection string");
		return false;
	}

	return true;
}


/*
 * StreamActionFromChar parses an action character as expected in a wal2json
 * entry and returns our own internal enum value for it.
 */
StreamAction
StreamActionFromChar(char action)
{
	switch (action)
	{
		case 'B':
		{
			return STREAM_ACTION_BEGIN;
		}

		case 'C':
		{
			return STREAM_ACTION_COMMIT;
		}

		case 'I':
		{
			return STREAM_ACTION_INSERT;
		}

		case 'U':
		{
			return STREAM_ACTION_UPDATE;
		}

		case 'D':
		{
			return STREAM_ACTION_DELETE;
		}

		case 'T':
		{
			return STREAM_ACTION_TRUNCATE;
		}

		case 'M':
		{
			return STREAM_ACTION_MESSAGE;
		}

		case 'X':
		{
			return STREAM_ACTION_SWITCH;
		}

		case 'K':
		{
			return STREAM_ACTION_KEEPALIVE;
		}

		case 'E':
		{
			return STREAM_ACTION_ENDPOS;
		}

		case 'R':
		{
			return STREAM_ACTION_ROLLBACK;
		}

		default:
		{
			log_error("Failed to parse JSON message action: \"%c\"", action);
			return STREAM_ACTION_UNKNOWN;
		}
	}

	/* keep compiler happy */
	return STREAM_ACTION_UNKNOWN;
}


/*
 * StreamActionToString returns a text representation of the action.
 */
char *
StreamActionToString(StreamAction action)
{
	switch (action)
	{
		case STREAM_ACTION_UNKNOWN:
		{
			return "unknown";
		}

		case STREAM_ACTION_BEGIN:
		{
			return "BEGIN";
		}

		case STREAM_ACTION_COMMIT:
		{
			return "COMMIT";
		}

		case STREAM_ACTION_INSERT:
		{
			return "INSERT";
		}

		case STREAM_ACTION_UPDATE:
		{
			return "UPDATE";
		}

		case STREAM_ACTION_DELETE:
		{
			return "DELETE";
		}

		case STREAM_ACTION_TRUNCATE:
		{
			return "TRUNCATE";
		}

		case STREAM_ACTION_MESSAGE:
		{
			return "MESSAGE";
		}

		case STREAM_ACTION_SWITCH:
		{
			return "SWITCH";
		}

		case STREAM_ACTION_KEEPALIVE:
		{
			return "KEEPALIVE";
		}

		case STREAM_ACTION_ENDPOS:
		{
			return "ENDPOS";
		}

		case STREAM_ACTION_ROLLBACK:
		{
			return "ROLLBACK";
		}

		default:
		{
			log_error("Failed to parse message action: \"%c\"", action);
			return "unknown";
		}
	}

	/* keep compiler happy */
	return "unknown";
}


/*
 * StreamActionIsTCL returns true if the action is part of the Transaction
 * Control Language.
 */
bool
StreamActionIsTCL(StreamAction action)
{
	switch (action)
	{
		case STREAM_ACTION_BEGIN:
		case STREAM_ACTION_COMMIT:
		case STREAM_ACTION_ROLLBACK:
		{
			return true;
		}

		default:
		{
			return false;
		}
	}

	/* keep compiler happy */
	return false;
}


/*
 * StreamActionIsDML returns true if the action is a DML.
 */
bool
StreamActionIsDML(StreamAction action)
{
	switch (action)
	{
		case STREAM_ACTION_INSERT:
		case STREAM_ACTION_UPDATE:
		case STREAM_ACTION_DELETE:
		case STREAM_ACTION_TRUNCATE:
		{
			return true;
		}

		default:
		{
			return false;
		}
	}

	/* keep compiler happy */
	return false;
}


/*
 * StreamActionIsInternal returns true if the action is internal.
 */
bool
StreamActionIsInternal(StreamAction action)
{
	switch (action)
	{
		case STREAM_ACTION_ENDPOS:
		case STREAM_ACTION_KEEPALIVE:
		case STREAM_ACTION_SWITCH:
		{
			return true;
		}

		default:
		{
			return false;
		}
	}

	/* keep compiler happy */
	return false;
}


static bool
stream_check_retained_sentinel(DatabaseCatalog *sourceDB)
{
	CopyDBSentinel sentinel = { 0 };
	if (!sentinel_get(sourceDB, &sentinel))
	{
		log_error("Could not read a valid sentinel in catalog \"%s\"; "
				  "retained replication slots require their recovery state",
				  sourceDB->dbfile);
		return false;
	}

	return true;
}


static bool
stream_check_retained_origins(CopyDataSpec *copySpecs, StreamSpecs *streamSpecs)
{
	PGSQL dst = { 0 };
	if (!pgsql_init(&dst, copySpecs->connStrings.target_pguri, PGSQL_CONN_TARGET))
	{
		return false;
	}

	for (int k = 0; k < streamSpecs->walWorkers; k++)
	{
		char workerOrigin[NAMEDATALEN] = { 0 };
		sformat(workerOrigin, sizeof(workerOrigin), "%s_w%d", streamSpecs->origin, k);
		char *name = k == 0 ? streamSpecs->origin : workerOrigin;
		uint32_t oid = 0;

		if (!pgsql_replication_origin_oid(&dst, name, &oid))
		{
			return false;
		}
		if (oid == 0)
		{
			log_error("Replication origin \"%s\" is missing; retained replication "
					  "slots require their recovery state", name);
			return false;
		}
	}

	return true;
}


bool
stream_check_cleanup_state(DatabaseCatalog *catalog, ReplicationCleanup *owner)
{
	if (!catalog_read_cleanup(catalog, owner))
	{
		return false;
	}
	if (owner->state == CLEANUP_IN_PROGRESS)
	{
		log_error("Replication cleanup was interrupted. Inspect the remaining "
				  "objects on the original databases and start in a fresh work directory.");
		return false;
	}
	if (owner->state == CLEANUP_COMPLETE)
	{
		log_error("Replication cleanup has completed. Start over with --restart.");
		return false;
	}
	return true;
}


static bool
stream_record_origin(CopyDataSpec *copySpecs, StreamSpecs *streamSpecs,
					 ReplicationCleanup *owner)
{
	IdentifySystem *system = &copySpecs->sourceSnapshot.stream.system;
	PGSQL src = { 0 };
	if (!pgsql_init(&src, copySpecs->connStrings.source_pguri, PGSQL_CONN_SOURCE) ||
		!pgsql_begin(&src) || !pgsql_database_identity(&src, owner->source))
	{
		pgsql_finish(&src);
		return false;
	}

	/* Match this SQL session to the replication session that created the slot. */
	char prefix[NAMEDATALEN];
	sformat(prefix, sizeof(prefix), "%" PRIu64 "/", system->identifier);
	if (system->identifier == 0 || !streq(PQdb(src.connection), system->dbname) ||
		strncmp(owner->source, prefix, strlen(prefix)) != 0)
	{
		owner->source[0] = '\0';
	}
	if (!pgsql_commit(&src))
	{
		return false;
	}
	owner->lsn = streamSpecs->slot.lsn;
	owner->workers = Max(1, streamSpecs->walWorkers);
	owner->performance = stream_uses_raw_spool(streamSpecs);
	strlcpy(owner->slot, streamSpecs->slot.slotName, sizeof(owner->slot));
	strlcpy(owner->origin, streamSpecs->origin, sizeof(owner->origin));
	return catalog_record_cleanup_owner(streamSpecs->sourceDB, owner);
}


static bool stream_create_origin(PGSQL *dst, bool resume, char *nodeName,
								 uint64_t startpos, bool *created);


/*
 * A retained single-slot run needs the original worker origins to distinguish
 * applied transactions from pending ones.
 */
bool
stream_setup_databases(CopyDataSpec *copySpecs, StreamSpecs *streamSpecs)
{
	ReplicationSlot *slot = &(streamSpecs->slot);

	ReplicationCleanup owner = { 0 };
	if (!stream_check_cleanup_state(streamSpecs->sourceDB, &owner))
	{
		return false;
	}
	if (owner.state == CLEANUP_OWNED && !streq(owner.origin, streamSpecs->origin))
	{
		log_error("The recorded replication origin differs from --origin");
		return false;
	}

	if (stream_uses_raw_spool(streamSpecs) && streamSpecs->walWorkers > 1 &&
		!copySpecs->sourceSnapshot.exportedCreateSlotSnapshot)
	{
		return stream_check_retained_sentinel(streamSpecs->sourceDB) &&
			   stream_check_retained_origins(copySpecs, streamSpecs);
	}

	if (!stream_create_sentinel(copySpecs, slot->lsn, InvalidXLogRecPtr))
	{
		/* errors have already been logged */
		return false;
	}

	PGSQL dst = { 0 };
	bool fresh = copySpecs->sourceSnapshot.exportedCreateSlotSnapshot;
	if (!pgsql_init(&dst, copySpecs->connStrings.target_pguri, PGSQL_CONN_TARGET) ||
		!pgsql_begin(&dst) || (fresh && !pgsql_database_identity(&dst, owner.target)))
	{
		pgsql_finish(&dst);
		return false;
	}
	bool created = false;
	bool ok = stream_create_origin(&dst, copySpecs->resume, streamSpecs->origin,
								   slot->lsn, &created);
	bool allCreated = created;
	for (int k = 1; ok && k < streamSpecs->walWorkers; k++)
	{
		char workerOrigin[NAMEDATALEN] = { 0 };
		sformat(workerOrigin, sizeof(workerOrigin), "%s_w%d", streamSpecs->origin, k);
		ok = stream_create_origin(&dst, copySpecs->resume, workerOrigin,
								  slot->lsn, &created);
		allCreated = allCreated && created;
	}
	if (!ok || !pgsql_commit(&dst))
	{
		pgsql_finish(&dst);
		return false;
	}

	/* A standalone setup can create fewer origins than a retained catalog lists. */
	return !allCreated || !fresh || stream_record_origin(copySpecs, streamSpecs, &owner);
}


typedef struct WalWorkerPublicationNames
{
	const char *slotName;
	PQExpBuffer names;
} WalWorkerPublicationNames;


static bool
stream_add_wal_worker_publication(void *ctx, WalWorkerTable *table)
{
	WalWorkerPublicationNames *context = (WalWorkerPublicationNames *) ctx;

	appendPQExpBuffer(context->names, "%s%s_t%u",
					  context->names->len == 0 ? "" : ",",
					  context->slotName,
					  table->oid);

	return !PQExpBufferBroken(context->names);
}


/*
 * stream_cleanup_wal_workers drops on the source the worker slots and the
 * per-table publications that the catalog lists, or with workers 0 every one
 * that matches the base slot name.
 */
static bool
stream_cleanup_wal_workers(PGSQL *src, const char *slotName, int workers,
						   const char *publications)
{
	if (workers == 0)
	{
		return pgsql_drop_wal_worker_slots(src, slotName) &&
			   pgsql_drop_wal_worker_publications(src, slotName, NULL);
	}

	for (int k = 1; k < workers; k++)
	{
		char workerSlot[NAMEDATALEN] = { 0 };

		sformat(workerSlot, sizeof(workerSlot), "%s_w%d", slotName, k);

		if (!pgsql_drop_replication_slot(src, workerSlot))
		{
			log_error("Failed to drop replication slot \"%s\"", workerSlot);
			return false;
		}
	}

	return publications == NULL || publications[0] == '\0' ||
		   pgsql_drop_wal_worker_publications(src, slotName, publications);
}


static bool
stream_drop_replication_setup(CopyDataSpec *copySpecs, PGSQL *src, PGSQL *dst,
							  ReplicationSlot *slot,
							  char *slotName, char *origin, int workers, bool sweep,
							  bool performance, bool legacyCleanup, const
							  char *publications)
{
	if (!pgsql_drop_replication_slot(src, slotName))
	{
		log_error("Failed to drop replication slot \"%s\"", slotName);
		return false;
	}

	/*
	 * SQLite with multiple workers creates only per-table publications.
	 */
	if ((performance || workers == 1) && slot->publicationAutoManaged &&
		!IS_EMPTY_STRING_BUFFER(slot->publicationName) &&
		!pgsql_drop_publication(src, slot->publicationName))
	{
		return false;
	}

	/*
	 * Only SQLite workers own per-worker slots and per-table publications.
	 * A lost legacy catalog falls back to the name pattern.
	 */
	if (!performance && (workers > 1 || sweep) &&
		!stream_cleanup_wal_workers(src, slotName, sweep ? 0 : workers, publications))
	{
		/* errors have already been logged */
		return false;
	}

	if (legacyCleanup)
	{
		log_info("Removing schema pgcopydb and its objects");
		if (!pgsql_execute(src, "drop schema if exists pgcopydb cascade"))
		{
			return false;
		}
	}
	else
	{
		log_info(
			"Removing schema pgcopydb is unnecessary for this run's local SQLite catalog");
	}

	if (!pgsql_commit(src))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Now cleanup the target database (replication origin).
	 */
	if (!pgsql_replication_origin_drop(dst, origin))
	{
		log_error("Failed to drop replication origin \"%s\"", origin);
		return false;
	}

	for (int k = 1; k < workers; k++)
	{
		char workerOrigin[NAMEDATALEN] = { 0 };

		sformat(workerOrigin, sizeof(workerOrigin), "%s_w%d", origin, k);

		if (!pgsql_replication_origin_drop(dst, workerOrigin))
		{
			log_error("Failed to drop replication origin \"%s\"", workerOrigin);
			return false;
		}
	}

	if (sweep && !pgsql_drop_wal_worker_origins(dst, origin))
	{
		log_error("Failed to drop the replication origins of WAL workers");
		return false;
	}

	if (!pgsql_commit(dst))
	{
		return false;
	}

	/*
	 * When we have dropped the replication slot, we can remove the snapshot
	 * file. The replication slot metadata is stored in the SQLite catalog and
	 * will be cleaned up with it.
	 */
	log_notice("Removing snapshot file \"%s\"", copySpecs->cfPaths.snfile);

	if (!unlink_file(copySpecs->cfPaths.snfile))
	{
		log_error("Failed to unlink the snapshot file \"%s\"",
				  copySpecs->cfPaths.snfile);
		return false;
	}

	return true;
}


/*
 * A NULL slot requests automatic cleanup of the objects recorded by this run.
 * Explicit cleanup can recover a legacy directory with the original names.
 */
bool
stream_cleanup_databases(CopyDataSpec *copySpecs, char *slotName, char *origin)
{
	DatabaseCatalog *catalog = &copySpecs->catalogs.source;
	ReplicationCleanup owner = { 0 };
	ReplicationSlot slot = { 0 };
	char tag[WAL_HIGH_TRAFFIC_TABLES_BUFSIZE] = { 0 };
	bool found = false;
	int workers = 1;
	bool automatic = slotName == NULL;

	if (catalog->db != NULL && !catalog_read_cleanup(catalog, &owner))
	{
		return false;
	}
	if (owner.state == CLEANUP_COMPLETE)
	{
		log_info("Replication cleanup has already completed");
		return true;
	}
	if (owner.state == CLEANUP_IN_PROGRESS)
	{
		log_error("Replication cleanup was interrupted. Inspect the remaining "
				  "objects on the original databases and start in a fresh work directory.");
		return false;
	}
	if (automatic && owner.state != CLEANUP_OWNED)
	{
		log_error("Refusing to restart: the catalog has no recorded cleanup owner. "
				  "Run stream cleanup with the original names before starting over.");
		return false;
	}

	if (catalog->db != NULL &&
		(!catalog_read_replication_slot(catalog, &slot) ||
		 !catalog_read_wal_worker_setup(catalog, &workers, tag, sizeof(tag), &found)))
	{
		log_error("Failed to read the replication slot from catalog \"%s\", "
				  "nothing was cleaned up", catalog->dbfile);
		return false;
	}
	bool performance = found && streq(tag, FOLLOW_MODE_PERFORMANCE_TAG);
	bool sweep = !found && IS_EMPTY_STRING_BUFFER(slot.slotName);
	if (found && (workers < 1 || workers > MAX_WAL_WORKERS))
	{
		log_error("Invalid worker count %d in %s catalog \"%s\"",
				  workers, performance ? "performance" : "sqlite", catalog->dbfile);
		return false;
	}

	if (owner.state == CLEANUP_OWNED)
	{
		if (!streq(slot.slotName, owner.slot) || slot.lsn != owner.lsn ||
			workers != owner.workers || performance != owner.performance ||
			(slot.publicationAutoManaged && !streq(slot.publicationName, owner.slot)) ||
			(!automatic && (!streq(slotName, owner.slot) || !streq(origin,
																   owner.origin))))
		{
			log_error("The requested replication setup does not match the recorded "
					  "source, target, names or worker topology; nothing was cleaned up");
			return false;
		}
		slotName = owner.slot;
		origin = owner.origin;
	}

	WalWorkerPublicationNames pubs = { .slotName = slotName };
	if (!performance && found && workers > 1)
	{
		pubs.names = createPQExpBuffer();
		if (pubs.names == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}
		if (!catalog_iter_wal_worker_table(catalog, &pubs,
										   &stream_add_wal_worker_publication))
		{
			destroyPQExpBuffer(pubs.names);
			return false;
		}
	}

	PGSQL src = { 0 }, dst = { 0 };
	bool ok = pgsql_init(&src, copySpecs->connStrings.source_pguri, PGSQL_CONN_SOURCE) &&
			  pgsql_init(&dst, copySpecs->connStrings.target_pguri, PGSQL_CONN_TARGET) &&
			  pgsql_begin(&src) && pgsql_begin(&dst);
	if (ok && owner.state == CLEANUP_OWNED)
	{
		char source[NAMEDATALEN] = { 0 }, target[NAMEDATALEN] = { 0 };
		ok = pgsql_database_identity(&src, source) && pgsql_database_identity(&dst,
																			  target);
		if (ok && ((automatic && (owner.source[0] == '\0' || owner.target[0] == '\0')) ||
				   (owner.source[0] != '\0' && !streq(source, owner.source)) ||
				   (owner.target[0] != '\0' && !streq(target, owner.target))))
		{
			log_error("Cannot verify the recorded source and target database identities. "
					  "Check both connections and permissions before cleanup.");
			ok = false;
		}
	}

	/* Both PostgreSQL transactions stay on the connections just checked. */
	ok = ok && catalog_close(catalog) && catalog_init(catalog) &&
		 catalog_start_cleanup(catalog) &&
		 stream_drop_replication_setup(copySpecs, &src, &dst, &slot, slotName, origin,
									   workers, sweep, performance,
									   !automatic && owner.state == CLEANUP_UNRECORDED,
									   pubs.names == NULL ? NULL : pubs.names->data) &&
		 catalog_finish_cleanup(catalog);
	pgsql_finish(&src);
	pgsql_finish(&dst);
	if (pubs.names != NULL)
	{
		destroyPQExpBuffer(pubs.names);
	}
	return ok;
}


/*
 * stream_create_origin creates a replication origin on the target database.
 */
static bool
stream_create_origin(PGSQL *dst, bool resume, char *nodeName, uint64_t startpos,
					 bool *created)
{
	uint32_t oid = 0;

	if (!pgsql_replication_origin_oid(dst, nodeName, &oid))
	{
		/* errors have already been logged */
		return false;
	}

	if (oid == 0)
	{
		if (!pgsql_replication_origin_create(dst, nodeName))
		{
			/* errors have already been logged */
			return false;
		}

		char startLSN[PG_LSN_MAXLENGTH] = { 0 };

		sformat(startLSN, sizeof(startLSN), "%X/%X", LSN_FORMAT_ARGS(startpos));

		if (!pgsql_replication_origin_advance(dst, nodeName, startLSN))
		{
			/* errors have already been logged */
			return false;
		}

		log_info("Created logical replication origin \"%s\" at LSN %X/%X",
				 nodeName,
				 LSN_FORMAT_ARGS(startpos));
	}
	else
	{
		uint64_t lsn = 0;

		if (!pgsql_replication_origin_progress(dst,
											   nodeName,
											   true,
											   &lsn))
		{
			/* errors have already been logged */
			return false;
		}

		/*
		 * We accept the current target origin position when --resume has been
		 * used, and also when a --startpos has been given that matches exactly
		 * the current tracked position.
		 */
		bool acceptTrackedLSN = resume || lsn == startpos;

		log_level(acceptTrackedLSN ? LOG_INFO : LOG_ERROR,
				  "Replication origin \"%s\" already exists at LSN %X/%X",
				  nodeName,
				  LSN_FORMAT_ARGS(lsn));

		if (!acceptTrackedLSN)
		{
			/* errors have already been logged */
			return false;
		}
	}

	*created = oid == 0;
	return true;
}


/*
 * stream_create_sentinel initializes a missing sentinel on resume only if
 * this process created the slot. Retained slots need their recovery state.
 */
bool
stream_create_sentinel(CopyDataSpec *copySpecs,
					   uint64_t startpos,
					   uint64_t endpos)
{
	DatabaseCatalog *sourceDB = &(copySpecs->catalogs.source);

	if (!copySpecs->resume ||
		copySpecs->sourceSnapshot.exportedCreateSlotSnapshot)
	{
		if (!sentinel_setup(sourceDB, startpos, endpos, copySpecs->resume))
		{
			log_error("Failed to create the sentinel table, see above for details");
			return false;
		}
	}

	return !copySpecs->resume || stream_check_retained_sentinel(sourceDB);
}


/*
 * stream_fetch_current_source_lsn connects to the given Postgres service and
 * fetches the current WAL LSN position by calling pg_current_wal_flush_lsn
 * there, or the variant of that function that is supported by this Postgres
 * version.
 */
bool
stream_fetch_current_lsn(uint64_t *lsn,
						 const char *pguri,
						 ConnectionType connectionType)
{
	PGSQL src = { 0 };

	if (!pgsql_init(&src, (char *) pguri, connectionType))
	{
		/* errors have already been logged */
		return false;
	}

	/* limit the amount of logging of the apply process */
	src.logSQL = false;

	uint64_t flushLSN = InvalidXLogRecPtr;

	if (!pgsql_begin(&src))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_server_version(&src))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_current_wal_flush_lsn(&src, &flushLSN))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_commit(&src))
	{
		/* errors have already been logged */
		return false;
	}

	*lsn = flushLSN;

	return true;
}
