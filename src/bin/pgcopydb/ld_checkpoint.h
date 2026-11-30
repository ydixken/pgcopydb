#ifndef LD_CHECKPOINT_H
#define LD_CHECKPOINT_H

#include "ld_dispatch.h"

typedef struct FollowCheckpoint
{
	uint64_t lowWaterMark;
	uint64_t required[MAX_WAL_WORKERS];
} FollowCheckpoint;

typedef struct FollowCheckpointCursor
{
	SpoolReader reader;
	DispatchLogReader assignments;
	SpoolAssignmentRecord assignment;
	uint64_t assignmentSegment;
	uint64_t scannedLSN;
	uint64_t watermark;
	bool opened;
	bool pending;
} FollowCheckpointCursor;

bool follow_checkpoint_valid(const FollowCheckpoint *checkpoint, unsigned int
							 workerCount);
bool follow_checkpoint_start(FollowCheckpoint *checkpoint,
							 const FollowWorkerProgress *progress, unsigned int
							 workerCount);
bool follow_checkpoint_open(FollowCheckpointCursor *cursor, const char *dirname,
							uint64_t storedW);

/* On failure the checkpoint is unchanged and the cursor must be reopened. */
bool follow_checkpoint_walk(FollowCheckpointCursor *cursor, FollowCheckpoint *checkpoint,
							const FollowWorkerProgress *progress, unsigned int
							workerCount,
							uint64_t assignedSeq);
void follow_checkpoint_close(FollowCheckpointCursor *cursor);

#endif
