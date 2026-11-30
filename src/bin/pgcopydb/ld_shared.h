#ifndef LD_SHARED_H
#define LD_SHARED_H

#include <stdbool.h>
#include <stdint.h>
#include <sys/types.h>

#include "defaults.h"

typedef struct FollowWorkerProgress
{
	uint64_t progress;          /* zero until the worker publishes its origin */
	uint64_t want;
	uint64_t sendingSeq;
	uint64_t holdGeneration;
	uint64_t finished;
} FollowWorkerProgress;

/* Inherited across fork. Use the atomic accessors for every shared field. */
typedef struct FollowShared
{
	FollowWorkerProgress workers[MAX_WAL_WORKERS];
	uint64_t durableSeq;
	uint64_t doneLSN;
	uint64_t confirmLSN;
	uint64_t assignedSeq;
	uint64_t lowWaterMark;
	uint64_t startReceive;
	uint64_t prefetchFeedback;
	uint64_t receiveReady;
	uint64_t receiveSuperseded;
	uint64_t go;
	uint64_t endpos;
	uint64_t holdGeneration;
	uint64_t cut;
	uint64_t finishLSN;
	uint64_t stop;
} FollowShared;

FollowShared * shared_create(void);
bool shared_destroy(FollowShared *shared);
uint64_t shared_load(const uint64_t *field);
void shared_store(uint64_t *field, uint64_t value);
bool shared_publish(FollowWorkerProgress *worker, uint64_t progress);
void shared_raise_want(FollowWorkerProgress *worker, uint64_t want);
bool shared_wait(const FollowShared *shared, const uint64_t *field,
				 uint64_t atLeast, pid_t parent);

#endif
