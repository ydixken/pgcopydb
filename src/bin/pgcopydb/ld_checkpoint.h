#ifndef LD_CHECKPOINT_H
#define LD_CHECKPOINT_H

#include "ld_dispatch.h"

typedef struct FollowCheckpoint
{
	uint64_t lowWaterMark;
	uint64_t required[MAX_WAL_WORKERS];
	uint64_t finishWatermark;
	uint64_t finishConfirm;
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

typedef enum
{
	FOLLOW_CUT_WAIT,
	FOLLOW_CUT_PUBLISH,
	FOLLOW_CUT_RESTART
} FollowCutDecision;

bool follow_checkpoint_valid(const FollowCheckpoint *checkpoint, unsigned int
							 workerCount);
bool follow_checkpoint_start(FollowCheckpoint *checkpoint,
							 const FollowWorkerProgress *progress, unsigned int
							 workerCount);
bool follow_checkpoint_open(FollowCheckpointCursor *cursor, const char *dirname,
							uint64_t storedW);
bool follow_checkpoint_open_before(FollowCheckpointCursor *cursor, const char *dirname,
								   uint64_t storedW, uint64_t readBeforeSeq);
bool follow_checkpoint_resume_gap(const char *dirname, uint64_t storedW,
								  const FollowCheckpoint *checkpoint,
								  uint64_t readBeforeSeq);

/* On failure the checkpoint is unchanged and the cursor must be reopened. */
bool follow_checkpoint_walk(FollowCheckpointCursor *cursor, FollowCheckpoint *checkpoint,
							const FollowWorkerProgress *progress, unsigned int
							workerCount,
							uint64_t assignedSeq);

/* Use the receiver's final sequence after walking the published assignments. */
bool follow_checkpoint_cover_cut(FollowCheckpointCursor *cursor, uint64_t cut,
								 uint64_t durableSeq, bool *covered);
void follow_checkpoint_close(FollowCheckpointCursor *cursor);

FollowCutDecision follow_cut_decide(uint64_t endpos, uint64_t priorCut, uint64_t
									generation,
									const FollowWorkerProgress *progress,
									unsigned int workerCount, uint64_t *cut);
uint64_t follow_cut_confirm(uint64_t cut, uint64_t doneLSN, uint64_t receiveConfirm,
							uint64_t watermark, uint64_t priorConfirm,
							const SpoolIndexRecord *next);

#endif
