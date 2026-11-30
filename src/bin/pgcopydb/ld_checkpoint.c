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
	return follow_checkpoint_open_before(cursor, dirname, storedW, 0);
}


bool
follow_checkpoint_open_before(FollowCheckpointCursor *cursor, const char *dirname,
							  uint64_t storedW, uint64_t readBeforeSeq)
{
	*cursor = (FollowCheckpointCursor) {
		.assignments = { .fd = -1 }, .watermark = storedW, .opened = true
	};

	for (int attempt = 0; attempt < 3; attempt++)
	{
		if (spool_reader_open_before(&cursor->reader, dirname, storedW, readBeforeSeq,
									 true, UINT64_MAX))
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
follow_checkpoint_index(FollowCheckpointCursor *cursor, bool *atEnd)
{
	SpoolReader *reader = &cursor->reader;
	uint64_t expected = reader->nextSeq;
	bool found = false;

	if (!spool_reader_next(reader, &found))
	{
		return false;
	}
	if (atEnd != NULL)
	{
		*atEnd = !found;
		if (!found)
		{
			return true;
		}
	}
	if (!found || reader->record.seq != expected ||
		reader->record.endLSN <= cursor->scannedLSN)
	{
		log_error("Checkpoint is missing ordered index record %" PRIu64, expected);
		return false;
	}
	cursor->scannedLSN = reader->record.endLSN;
	return true;
}


bool
follow_checkpoint_resume_gap(const char *dirname, uint64_t storedW,
							 const FollowCheckpoint *checkpoint, uint64_t readBeforeSeq)
{
	uint64_t before = checkpoint->finishWatermark;
	uint64_t confirm = checkpoint->finishConfirm;
	if (confirm == 0 || storedW >= confirm)
	{
		return true;
	}
	if (storedW == 0 || before < storedW || before > checkpoint->lowWaterMark)
	{
		log_error(
			"Refusing to resume: single-slot finish interval has no committed prefix");
		return false;
	}

	FollowCheckpointCursor cursor = { 0 };
	if (!follow_checkpoint_open_before(&cursor, dirname, storedW, readBeforeSeq))
	{
		return false;
	}
	bool sawWatermark = before == storedW;
	bool valid = false;
	bool atEnd = false;
	while (follow_checkpoint_index(&cursor, &atEnd))
	{
		if (atEnd)
		{
			valid = sawWatermark;
			break;
		}
		SpoolIndexRecord *next = &cursor.reader.record;
		if (next->endLSN > before)
		{
			/* The next COMMIT may start exactly at the old safe confirm position. */
			valid = sawWatermark && next->finalLSN >= confirm &&
					next->endLSN > next->finalLSN;
			break;
		}
		sawWatermark = sawWatermark || next->endLSN == before;
	}
	follow_checkpoint_close(&cursor);
	if (!valid)
	{
		log_error(
			"Refusing to resume: retained index contradicts single-slot finish interval");
	}
	return valid;
}


static bool
follow_checkpoint_assign(FollowCheckpointCursor *cursor, unsigned int workerCount)
{
	SpoolReader *reader = &cursor->reader;
	uint64_t expected = reader->record.seq;
	bool found = false;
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
	while (cursor->scannedLSN > cursor->watermark ||
		   cursor->reader.nextSeq <= assignedSeq)
	{
		if (cursor->scannedLSN <= cursor->watermark && !follow_checkpoint_index(cursor,
																				NULL))
		{
			follow_checkpoint_close(cursor);
			return false;
		}
		if (cursor->scannedLSN <= cursor->watermark)
		{
			continue;
		}
		if (cursor->reader.record.seq > assignedSeq)
		{
			break;
		}
		if (!cursor->pending && !follow_checkpoint_assign(cursor, workerCount))
		{
			follow_checkpoint_close(cursor);
			return false;
		}

		const SpoolAssignmentRecord *assignment = &cursor->assignment;
		if (assignment->endLSN > progress[assignment->worker].progress)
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


bool
follow_checkpoint_cover_cut(FollowCheckpointCursor *cursor, uint64_t cut,
							uint64_t durableSeq, bool *covered)
{
	*covered = false;
	if (!cursor->opened || cut == 0 || cut < cursor->watermark)
	{
		follow_checkpoint_close(cursor);
		return false;
	}
	if (cursor->reader.nextSeq == 0 || cursor->reader.nextSeq - 1 > durableSeq)
	{
		log_error("Checkpoint index prefix exceeds durable transaction %" PRIu64,
				  durableSeq);
		follow_checkpoint_close(cursor);
		return false;
	}

	/* Look past the assignment bound without losing the next record for the walk. */
	while (cursor->scannedLSN <= cursor->watermark &&
		   cursor->reader.nextSeq <= durableSeq)
	{
		if (!follow_checkpoint_index(cursor, NULL))
		{
			follow_checkpoint_close(cursor);
			return false;
		}
	}

	*covered = cursor->scannedLSN <= cursor->watermark || cursor->scannedLSN > cut;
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


FollowCutDecision
follow_cut_decide(uint64_t endpos, uint64_t priorCut, uint64_t generation,
				  const FollowWorkerProgress *progress, unsigned int workerCount,
				  uint64_t *cut)
{
	if (endpos == 0 || generation == 0 || workerCount < 2 ||
		workerCount > MAX_WAL_WORKERS)
	{
		return FOLLOW_CUT_WAIT;
	}

	uint64_t candidate = endpos;
	for (unsigned int k = 0; k < workerCount; k++)
	{
		if (progress[k].holdGeneration != generation || progress[k].progress == 0)
		{
			return FOLLOW_CUT_WAIT;
		}
		candidate = Max(candidate, progress[k].progress);
	}

	/* The previous cut may be ahead of the WAL that receive has reached. */
	if (candidate < priorCut)
	{
		return FOLLOW_CUT_RESTART;
	}

	*cut = candidate;
	return FOLLOW_CUT_PUBLISH;
}


uint64_t
follow_cut_confirm(uint64_t cut, uint64_t doneLSN, uint64_t receiveConfirm,
				   uint64_t watermark, uint64_t priorConfirm,
				   const SpoolIndexRecord *next)
{
	/* An earlier stop needs the committed prefix or an already certified cut. */
	if (doneLSN == 0 || doneLSN > cut || receiveConfirm == 0 ||
		receiveConfirm > doneLSN || watermark > cut ||
		(doneLSN < cut && watermark < cut && priorConfirm != cut))
	{
		return 0;
	}

	uint64_t confirm = doneLSN == cut ? receiveConfirm : cut;
	if (next != NULL)
	{
		if (next->endLSN <= cut || next->finalLSN == 0 ||
			next->finalLSN < watermark || next->finalLSN >= next->endLSN)
		{
			return 0;
		}

		/* Receive may have prefetched the COMMIT that straddles the cut. */
		confirm = Min(confirm, next->finalLSN);
	}

	return Max(confirm, watermark);
}
