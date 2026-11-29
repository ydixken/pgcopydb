#ifndef LD_DISPATCH_H
#define LD_DISPATCH_H

#include "defaults.h"
#include "ld_keys.h"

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

#endif
