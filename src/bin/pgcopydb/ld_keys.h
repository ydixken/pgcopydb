#ifndef LD_KEYS_H
#define LD_KEYS_H

#include "ld_facts.h"

typedef enum
{
	BARRIER_NONE, BARRIER_TRUNCATE, BARRIER_RELATION, BARRIER_DEFINITION,
	BARRIER_ROW_LIMIT
} DispatchBarrier;

typedef struct DispatchTableKey
{
	uint32_t oid;
	bool writer;
} DispatchTableKey;

typedef struct DispatchKeys
{
	PQExpBufferData rows;           /* uint64_t hashes, empty above the row limit */
	PQExpBufferData tables;         /* one DispatchTableKey per relation used */
	uint64_t changes;
	DispatchBarrier barrier;
} DispatchKeys;

typedef bool (*DispatchClassify)(void *arg, PgoutputRelationCache *relation,
								 RelationClass *class);

struct DispatchKeyRelation;
struct DispatchKeyField;

/* Keep one extractor per spool pass, including the last used definitions. */
typedef struct DispatchKeyExtractor
{
	uint64_t rowLimit;
	DispatchClassify classify;
	void *arg;
	struct DispatchKeyRelation *relations;
	uint64_t transaction;
	bool restoring;
	struct DispatchKeyField *oldFields;
	int oldCapacity;
} DispatchKeyExtractor;

int dispatch_keys_row_limit(void);
void dispatch_keys_init(DispatchKeys *keys);
void dispatch_keys_free(DispatchKeys *keys);
bool dispatch_keys_seed(DispatchKeyExtractor *extractor, uint32_t oid,
						uint64_t offset, bool uncertain);
bool dispatch_keys_read(DispatchKeyExtractor *extractor, SpoolReader *reader,
						struct StreamContext *context, DispatchKeys *keys);
void dispatch_keys_close(DispatchKeyExtractor *extractor);

#endif
