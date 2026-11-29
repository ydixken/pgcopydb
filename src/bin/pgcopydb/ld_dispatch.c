#include "postgres.h"
#include "postgres_fe.h"

#include "ld_dispatch.h"
#include "log.h"

typedef struct DispatchMapEntry
{
	DispatchMapKey key;
	DispatchWriter writer;
	UT_hash_handle hh;
} DispatchMapEntry;


static DispatchMapEntry *
dispatch_map_entry(const DispatchMap *map, DispatchMapKey key)
{
	DispatchMapEntry *entry = NULL;
	HASH_FIND(hh, map->entries, &key, sizeof(key), entry);
	return entry;
}


const DispatchWriter *
dispatch_map_find(const DispatchMap *map, uint64_t hash, bool table)
{
	DispatchMapEntry *entry = dispatch_map_entry(map, (DispatchMapKey) { hash, table });
	return entry == NULL ? NULL : &entry->writer;
}


/* shortcut: one heap entry per key, use open addressing if dispatcher memory limits scale. */
static bool
dispatch_map_write(DispatchMap *map, DispatchTxn *txn, unsigned int worker,
				   DispatchMapKey key)
{
	DispatchMapEntry *entry = dispatch_map_entry(map, key);

	if (entry == NULL)
	{
		entry = (DispatchMapEntry *) malloc(sizeof(DispatchMapEntry));
		if (entry == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}

		entry->key = key;
		HASH_ADD(hh, map->entries, key, sizeof(key), entry);
		map->count++;
		map->peak = Max(map->peak, map->count);
	}

	entry->writer = (DispatchWriter) {
		txn->seq, txn->endLSN, worker
	};
	txn->keys[txn->keyCount++] = key;
	return true;
}


bool
dispatch_map_add(DispatchMap *map, const SpoolIndexRecord *record,
				 unsigned int worker, const DispatchKeys *keys)
{
	if (worker >= MAX_WAL_WORKERS || record->seq == 0 || record->endLSN == 0)
	{
		log_error("Invalid dispatch assignment");
		return false;
	}

	DispatchQueue *queue = &map->workers[worker];
	if (queue->tail != NULL &&
		(queue->tail->seq >= record->seq || queue->tail->endLSN >= record->endLSN))
	{
		log_error("Dispatch assignments are out of order for worker %u", worker);
		return false;
	}

	/* Barrier ordering is handled by the drain, so only charge its queue work. */
	size_t rowCount = 0;
	size_t tableCount = 0;
	if (keys->barrier == BARRIER_NONE)
	{
		rowCount = keys->rows.len / sizeof(uint64_t);
		tableCount = keys->tables.len / sizeof(DispatchTableKey);
	}

	size_t keyCount = rowCount + tableCount;
	if (keyCount > (SIZE_MAX - sizeof(DispatchTxn)) / sizeof(DispatchMapKey))
	{
		log_error("Dispatch assignment has too many keys");
		return false;
	}

	DispatchTxn *txn = (DispatchTxn *) malloc(sizeof(DispatchTxn) +
											  keyCount * sizeof(DispatchMapKey));
	if (txn == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	*txn = (DispatchTxn) {
		.seq = record->seq, .endLSN = record->endLSN, .changes = record->changes
	};
	if (queue->tail == NULL)
	{
		queue->head = txn;
	}
	else
	{
		queue->tail->next = txn;
	}
	queue->tail = txn;

	for (size_t i = 0; i < rowCount; i++)
	{
		uint64_t hash;
		const char *row = keys->rows.data + i * sizeof(hash);
		memcpy(&hash, row, sizeof(hash)); /* IGNORE-BANNED */
		if (!dispatch_map_write(map, txn, worker, (DispatchMapKey) { hash, false }))
		{
			return false;
		}
	}

	for (size_t i = 0; i < tableCount; i++)
	{
		DispatchTableKey table;
		const char *data = keys->tables.data + i * sizeof(table);
		memcpy(&table, data, sizeof(table)); /* IGNORE-BANNED */
		if (!table.writer)
		{
			continue;
		}
		if (!dispatch_map_write(map, txn, worker, (DispatchMapKey) { table.oid, true }))
		{
			return false;
		}
	}

	return true;
}


bool
dispatch_map_replay(DispatchMap *map, const SpoolIndexRecord *txn,
					unsigned int worker, const DispatchKeys *keys,
					uint64_t watermark, uint64_t progress)
{
	return txn->endLSN <= watermark || txn->endLSN <= progress ||
		   dispatch_map_add(map, txn, worker, keys);
}


void
dispatch_map_release(DispatchMap *map, unsigned int worker, uint64_t progress)
{
	DispatchQueue *queue = &map->workers[worker];

	while (queue->head != NULL && queue->head->endLSN <= progress)
	{
		DispatchTxn *txn = queue->head;
		for (size_t i = 0; i < txn->keyCount; i++)
		{
			DispatchMapEntry *entry = dispatch_map_entry(map, txn->keys[i]);
			if (entry != NULL && entry->writer.seq == txn->seq)
			{
				HASH_DEL(map->entries, entry);
				free(entry);
				map->count--;
			}
		}
		queue->head = txn->next;
		free(txn);
	}

	if (queue->head == NULL)
	{
		queue->tail = NULL;
	}
}


void
dispatch_map_clear(DispatchMap *map)
{
	DispatchMapEntry *entry = NULL;
	DispatchMapEntry *next = NULL;

	HASH_ITER(hh, map->entries, entry, next)
	{
		HASH_DEL(map->entries, entry);
		free(entry);
	}
	map->count = 0;
}


void
dispatch_map_free(DispatchMap *map)
{
	for (unsigned int worker = 0; worker < MAX_WAL_WORKERS; worker++)
	{
		dispatch_map_release(map, worker, UINT64_MAX);
	}
	map->peak = 0;
}


static unsigned int
dispatch_least_loaded(const DispatchMap *map, const FollowWorkerProgress *workers,
					  unsigned int workerCount)
{
	unsigned int best = 0;
	uint64_t leastRows = UINT64_MAX;

	for (unsigned int worker = 0; worker < workerCount && leastRows > 0; worker++)
	{
		uint64_t rows = 0;
		for (const DispatchTxn *txn = map->workers[worker].head;
			 txn != NULL && rows < leastRows; txn = txn->next)
		{
			if (txn->endLSN > workers[worker].progress)
			{
				rows += Min(txn->changes, leastRows - rows);
			}
		}
		if (rows < leastRows)
		{
			leastRows = rows;
			best = worker;
		}
	}

	return best;
}


static int
dispatch_writer_compare(const void *left, const void *right)
{
	const DispatchWriter *a = *(const DispatchWriter *const *) left;
	const DispatchWriter *b = *(const DispatchWriter *const *) right;
	return (a->seq > b->seq) - (a->seq < b->seq);
}


bool
dispatch_assign(const DispatchMap *map, const SpoolIndexRecord *txn,
				const DispatchKeys *keys, const FollowWorkerProgress *workers,
				unsigned int workerCount, DispatchAssignment *assignment)
{
	if (workerCount == 0 || workerCount > MAX_WAL_WORKERS ||
		txn->seq == 0 || txn->endLSN == 0)
	{
		return false;
	}

	size_t rowCount = keys->rows.len / sizeof(uint64_t);
	size_t tableCount = keys->tables.len / sizeof(DispatchTableKey);
	size_t keyCount = rowCount + tableCount;

	const DispatchWriter *inlineDeps[16];
	const DispatchWriter **deps = inlineDeps;
	if (keyCount > sizeof(inlineDeps) / sizeof(inlineDeps[0]))
	{
		if (keyCount > SIZE_MAX / sizeof(*deps))
		{
			return false;
		}
		deps = malloc(keyCount * sizeof(*deps));
		if (deps == NULL)
		{
			return false;
		}
	}

	size_t depCount = 0;
	bool valid = true;
	for (size_t i = 0; i < keyCount; i++)
	{
		DispatchMapKey key;
		if (i < rowCount)
		{
			uint64_t hash;
			const char *row = keys->rows.data + i * sizeof(hash);
			memcpy(&hash, row, sizeof(hash)); /* IGNORE-BANNED */
			key = (DispatchMapKey) {
				hash, false
			};
		}
		else
		{
			DispatchTableKey table;
			const char *data = keys->tables.data + (i - rowCount) * sizeof(table);
			memcpy(&table, data, sizeof(table)); /* IGNORE-BANNED */
			key = (DispatchMapKey) {
				table.oid, true
			};
		}

		DispatchMapEntry *entry = dispatch_map_entry(map, key);
		if (entry == NULL)
		{
			continue;
		}
		const DispatchWriter *writer = &entry->writer;
		if (writer->worker >= workerCount ||
			writer->seq >= txn->seq || writer->endLSN >= txn->endLSN)
		{
			valid = false;
			break;
		}
		if (writer->endLSN > workers[writer->worker].progress)
		{
			deps[depCount++] = writer;
		}
	}

	size_t votes[MAX_WAL_WORKERS] = { 0 };
	uint64_t waitLSN[MAX_WAL_WORKERS] = { 0 };
	if (valid && depCount > 0)
	{
		if (depCount > 1)
		{
			qsort(deps, depCount, sizeof(*deps), dispatch_writer_compare); /* IGNORE-BANNED */
		}

		/* A transaction that wrote several matching keys gets one vote. */
		for (size_t i = 0; i < depCount; i++)
		{
			const DispatchWriter *writer = deps[i];
			if (i == 0 || writer->seq != deps[i - 1]->seq)
			{
				votes[writer->worker]++;
				waitLSN[writer->worker] = Max(waitLSN[writer->worker], writer->endLSN);
			}
		}
	}

	if (deps != inlineDeps)
	{
		free(deps);
	}
	if (!valid)
	{
		return false;
	}

	*assignment = (DispatchAssignment) {
		0
	};
	if (depCount == 0)
	{
		assignment->worker = dispatch_least_loaded(map, workers, workerCount);
		return true;
	}

	for (unsigned int worker = 1; worker < workerCount; worker++)
	{
		if (votes[worker] > votes[assignment->worker])
		{
			assignment->worker = worker;
		}
	}

	for (unsigned int worker = 0; worker < workerCount; worker++)
	{
		if (worker != assignment->worker && waitLSN[worker] != 0)
		{
			assignment->waits[assignment->waitCount++] =
				(DispatchWait) {
				worker, waitLSN[worker]
			};
		}
	}

	return true;
}


bool
dispatch_budget_open(const DispatchMap *map, const FollowWorkerProgress *workers,
					 unsigned int workerCount, int groupMaxTxns, int groupMaxRows)
{
	if (workerCount == 0 || workerCount > MAX_WAL_WORKERS ||
		groupMaxTxns <= 0 || groupMaxRows <= 0)
	{
		return false;
	}

	uint64_t txnLimit = 4ULL * workerCount * groupMaxTxns;
	uint64_t rowLimit = 4ULL * workerCount * groupMaxRows;
	uint64_t txns = 0;
	uint64_t rows = 0;

	for (unsigned int worker = 0; worker < workerCount; worker++)
	{
		for (const DispatchTxn *txn = map->workers[worker].head;
			 txn != NULL; txn = txn->next)
		{
			if (txn->endLSN <= workers[worker].progress ||
				(txn->changes > (uint64_t) groupMaxRows &&
				 txn->seq == workers[worker].sendingSeq))
			{
				continue;
			}
			if (++txns >= txnLimit || txn->changes >= rowLimit - rows)
			{
				return false;
			}
			rows += txn->changes;
		}
	}

	return true;
}
