/* Single-slot apply worker scheduling. */
#ifndef LD_WORKER_H
#define LD_WORKER_H

#include <stdbool.h>
#include <stdint.h>

typedef enum WorkerAction
{
	WORKER_STOP,
	WORKER_COMMIT,
	WORKER_FORCE_COMMIT,
	WORKER_ACK_HOLD,
	WORKER_IDLE,
	WORKER_SKIP,
	WORKER_WAIT,
	WORKER_SEND,
	WORKER_FINISH
} WorkerAction;

typedef struct WorkerDecision
{
	bool stopping;
	bool go;
	bool groupOpen;
	bool groupLimit;
	bool groupBarrier;
	bool hasRecord;
	bool assignedElsewhere;
	bool waiting;
	bool barrier;
	uint64_t holdGeneration;
	uint64_t acknowledgedHold;
	uint64_t seq;
	uint64_t endLSN;
	uint64_t origin;
	uint64_t want;
	uint64_t lastSent;
	uint64_t cut;
	uint64_t finishLSN;
} WorkerDecision;

WorkerAction worker_next_action(const WorkerDecision *state);

#endif
