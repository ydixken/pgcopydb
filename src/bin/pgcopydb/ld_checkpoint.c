#include <inttypes.h>

#include "postgres_fe.h"

#include "ld_checkpoint.h"
#include "log.h"
#include "pg_utils.h"


bool
follow_checkpoint_valid(const FollowCheckpoint *checkpoint, unsigned int workerCount)
{
	if (workerCount < 2 || workerCount > MAX_WAL_WORKERS)
	{
		return false;
	}

	uint64_t max = 0;
	for (unsigned int i = 0; i < workerCount; i++)
	{
		uint64_t required = checkpoint->required[i];
		if (required == 0 && checkpoint->lowWaterMark > 0)
		{
			return false;
		}
		max = Max(max, required);
	}
	return max == checkpoint->lowWaterMark;
}


bool
follow_checkpoint_start(FollowCheckpoint *checkpoint,
						const FollowWorkerProgress *progress, unsigned int workerCount)
{
	if (!follow_checkpoint_valid(checkpoint, workerCount))
	{
		log_error("Invalid worker origin floors in stored checkpoint");
		return false;
	}

	uint64_t start = progress[0].progress;
	bool bootstrap = checkpoint->lowWaterMark == 0;
	for (unsigned int i = 0; i < workerCount; i++)
	{
		uint64_t published = progress[i].progress;
		if (published == 0)
		{
			log_error("Checkpoint worker %u has no published origin", i);
			return false;
		}
		if (bootstrap && published != start)
		{
			log_error("Initial checkpoint requires a common worker origin");
			return false;
		}
		if (published < checkpoint->required[i])
		{
			log_error(
				"Refusing to resume: worker %u origin %X/%X is below its checkpoint floor %X/%X",
				i, LSN_FORMAT_ARGS(published), LSN_FORMAT_ARGS(
					checkpoint->required[i]));
			return false;
		}
	}

	if (bootstrap)
	{
		checkpoint->lowWaterMark = start;
		for (unsigned int i = 0; i < workerCount; i++)
		{
			checkpoint->required[i] = start;
		}
	}
	return true;
}


bool
follow_checkpoint_open(FollowCheckpointCursor *cursor, const char *dirname,
					   uint64_t storedW)
{
	*cursor = (FollowCheckpointCursor) {
		.assignments = { .fd = -1 }, .watermark = storedW, .opened = true
	};

	for (int attempt = 0; attempt < 3; attempt++)
	{
		if (spool_reader_open_index(&cursor->reader, dirname, storedW))
		{
			if (!cursor->reader.missingPrefix)
			{
				return true;
			}
			log_error("Checkpoint is missing its spool prefix at %X/%X",
					  LSN_FORMAT_ARGS(storedW));
			break;
		}
		if (!cursor->reader.missingFile || attempt == 2)
		{
			break;
		}

		/* Cleanup can remove an old segment between listing and opening it. */
		spool_reader_close(&cursor->reader);
	}
	follow_checkpoint_close(cursor);
	return false;
}


static bool
follow_checkpoint_read(FollowCheckpointCursor *cursor, unsigned int workerCount)
{
	SpoolReader *reader = &cursor->reader;
	uint64_t expected = reader->nextSeq;
	bool found = false;

	if (!spool_reader_next(reader, &found))
	{
		return false;
	}
	if (!found || reader->record.seq != expected ||
		reader->record.endLSN <= cursor->scannedLSN)
	{
		log_error("Checkpoint is missing ordered index record %" PRIu64, expected);
		return false;
	}
	cursor->scannedLSN = reader->record.endLSN;

	/* The persisted proof already covers these records, even after cleanup. */
	if (cursor->scannedLSN <= cursor->watermark)
	{
		return true;
	}

	if (cursor->assignmentSegment != reader->segment)
	{
		dispatch_log_close(&cursor->assignments);
		if (!dispatch_log_open(&cursor->assignments, reader->dirname, reader->segment))
		{
			return false;
		}
		cursor->assignmentSegment = reader->segment;
	}

	SpoolAssignmentRecord *assignment = &cursor->assignment;
	do {
		if (!dispatch_log_next(&cursor->assignments, expected, assignment, &found))
		{
			return false;
		}
	} while (found && assignment->seq < expected);
	if (!found || assignment->seq != expected || assignment->endLSN !=
		cursor->scannedLSN ||
		assignment->worker >= workerCount)
	{
		log_error("Checkpoint is missing valid assignment for transaction %" PRIu64,
				  expected);
		return false;
	}
	cursor->pending = true;
	return true;
}


bool
follow_checkpoint_walk(FollowCheckpointCursor *cursor, FollowCheckpoint *checkpoint,
					   const FollowWorkerProgress *progress, unsigned int workerCount,
					   uint64_t assignedSeq)
{
	if (!cursor->opened || checkpoint->lowWaterMark != cursor->watermark ||
		workerCount < 2 || workerCount > MAX_WAL_WORKERS)
	{
		follow_checkpoint_close(cursor);
		return false;
	}

	FollowCheckpoint candidate = *checkpoint;
	while (cursor->pending || cursor->reader.nextSeq <= assignedSeq)
	{
		if (!cursor->pending && !follow_checkpoint_read(cursor, workerCount))
		{
			follow_checkpoint_close(cursor);
			return false;
		}
		if (!cursor->pending)
		{
			continue;
		}

		const SpoolAssignmentRecord *assignment = &cursor->assignment;
		if (assignment->seq > assignedSeq ||
			assignment->endLSN > progress[assignment->worker].progress)
		{
			break;
		}
		candidate.required[assignment->worker] = assignment->endLSN;
		cursor->watermark = assignment->endLSN;
		cursor->pending = false;
	}
	candidate.lowWaterMark = cursor->watermark;
	*checkpoint = candidate;
	return true;
}


void
follow_checkpoint_close(FollowCheckpointCursor *cursor)
{
	if (cursor->opened)
	{
		dispatch_log_close(&cursor->assignments);
		spool_reader_close(&cursor->reader);
		*cursor = (FollowCheckpointCursor) {
			0
		};
	}
}
