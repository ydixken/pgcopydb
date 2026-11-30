#ifndef LD_DISPATCH_H
#define LD_DISPATCH_H

#include "defaults.h"
#include "ld_keys.h"
#include "ld_shared.h"

typedef struct DispatchMapKey
{
	uint64_t hash;
	uint64_t table;
} DispatchMapKey;

typedef struct DispatchWriter
{
	uint64_t seq;
	uint64_t endLSN;
	unsigned int worker;
} DispatchWriter;

typedef struct DispatchTxn
{
	struct DispatchTxn *next;
	uint64_t seq;
	uint64_t endLSN;
	uint64_t changes;
	size_t keyCount;
	DispatchMapKey keys[];
} DispatchTxn;

typedef struct DispatchQueue
{
	DispatchTxn *head;
	DispatchTxn *tail;
} DispatchQueue;

struct DispatchMapEntry;

typedef struct DispatchMap
{
	struct DispatchMapEntry *entries;
	DispatchQueue workers[MAX_WAL_WORKERS];
	size_t count;
	size_t peak;
} DispatchMap;

typedef struct DispatchWait
{
	unsigned int worker;
	uint64_t endLSN;
} DispatchWait;

typedef struct DispatchAssignment
{
	unsigned int worker;
	unsigned int waitCount;
	DispatchWait waits[MAX_WAL_WORKERS - 1];
} DispatchAssignment;

typedef struct DispatchLogReader
{
	char filename[MAXPGPATH];
	int fd;
	uint64_t nextSeq;
	uint64_t offset;
} DispatchLogReader;

typedef struct DispatchRunOptions
{
	const char *dirname;
	FollowShared *shared;
	pid_t parent;
	unsigned int workerCount;
	int groupMaxTxns;
	int groupMaxRows;
	uint64_t barrierRows;
	DatabaseCatalog *catalog;
	PGSQL *target;

	/* Read-only preflight uses the prefix the spool can recover. */
	uint64_t readBeforeSeq;
	uint64_t relationEnd;

	/* A sync hook must make fd durable before returning success. */
	bool (*sync)(const char *path, int fd, void *context);
	void *syncContext;
} DispatchRunOptions;

const DispatchWriter * dispatch_map_find(const DispatchMap *map, uint64_t hash, bool
										 table);

/* Add in source commit order. On failure, discard the map. */
bool dispatch_map_add(DispatchMap *map, const SpoolIndexRecord *txn,
					  unsigned int worker, const DispatchKeys *keys);
bool dispatch_map_replay(DispatchMap *map, const SpoolIndexRecord *txn,
						 unsigned int worker, const DispatchKeys *keys,
						 uint64_t watermark, uint64_t progress);
void dispatch_map_release(DispatchMap *map, unsigned int worker, uint64_t progress);
void dispatch_map_clear(DispatchMap *map);
void dispatch_map_free(DispatchMap *map);

/* Pass a local snapshot of the shared worker fields. */
bool dispatch_assign(const DispatchMap *map, const SpoolIndexRecord *txn,
					 const DispatchKeys *keys, const FollowWorkerProgress *workers,
					 unsigned int workerCount, DispatchAssignment *assignment);
bool dispatch_budget_open(const DispatchMap *map, const FollowWorkerProgress *workers,
						  unsigned int workerCount, int groupMaxTxns, int groupMaxRows);

bool dispatch_log_open(DispatchLogReader *reader, const char *dirname, uint64_t segment);
bool dispatch_log_next(DispatchLogReader *reader, uint64_t publishedSeq,
					   SpoolAssignmentRecord *record, bool *found);
void dispatch_log_close(DispatchLogReader *reader);
bool dispatch_run(const DispatchRunOptions *options);
bool dispatch_checkpoint_bound(const char *dirname, uint64_t watermark,
							   unsigned int workerCount, uint64_t *assignedSeq);
bool dispatch_validate_facts(const char *dirname, DatabaseCatalog *catalog,
							 PGSQL *target, uint64_t watermark, uint64_t relationEnd);
bool dispatch_validate_resume(const DispatchRunOptions *options, uint64_t watermark,
							  const FollowWorkerProgress *progress, uint64_t *assignedSeq,
							  bool *originAssigned);

#endif
