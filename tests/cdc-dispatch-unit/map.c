#include <stdio.h>
#include <stdlib.h>

#include "ld_dispatch.h"


static void
check(bool ok, const char *what)
{
	if (!ok)
	{
		printf("FAIL: %s\n", what);
		exit(1);
	}
}


static void
set_keys(DispatchKeys *keys, const SpoolIndexRecord *txn,
		 const uint64_t *rows, size_t rowCount, const DispatchTableKey *table)
{
	resetPQExpBuffer(&keys->rows);
	resetPQExpBuffer(&keys->tables);
	keys->changes = txn->changes;
	keys->barrier = BARRIER_NONE;
	if (rowCount > 0)
	{
		appendBinaryPQExpBuffer(&keys->rows, (const char *) rows,
								rowCount * sizeof(*rows));
	}
	if (table != NULL)
	{
		appendBinaryPQExpBuffer(&keys->tables, (const char *) table, sizeof(*table));
	}
	check(!PQExpBufferBroken(&keys->rows) && !PQExpBufferBroken(&keys->tables),
		  "allocate map fixture keys");
}


static bool
is_writer(const DispatchMap *map, uint64_t hash, bool table,
		  uint64_t seq, uint64_t endLSN, unsigned int worker)
{
	const DispatchWriter *writer = dispatch_map_find(map, hash, table);
	return writer != NULL && writer->seq == seq && writer->endLSN == endLSN &&
		   writer->worker == worker;
}


static void
test_release(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	SpoolIndexRecord older = { .seq = 1, .finalLSN = 19, .endLSN = 20, .changes = 2 };
	SpoolIndexRecord later = { .seq = 2, .finalLSN = 29, .endLSN = 30, .changes = 2 };
	SpoolIndexRecord next = { .seq = 3, .finalLSN = 39, .endLSN = 40, .changes = 1 };
	DispatchTableKey table = { .oid = 7, .writer = true };

	set_keys(keys, &older, (uint64_t[]) { 0, 7 }, 2, &table);
	check(dispatch_map_add(&map, &older, 0, keys) && map.count == 3 &&
		  is_writer(&map, 0, false, 1, 20, 0), "record all keys including hash zero");
	set_keys(keys, &later, (uint64_t[]) { 7, 7 }, 2, NULL);
	check(dispatch_map_add(&map, &later, 1, keys) && map.count == 3 &&
		  is_writer(&map, 7, false, 2, 30, 1) && is_writer(&map, 7, true, 1, 20, 0),
		  "last row writer wins independently of the table writer");
	set_keys(keys, &next, (uint64_t[]) { 9 }, 1, NULL);
	check(dispatch_map_add(&map, &next, 1, keys) && map.count == 4 && map.peak == 4,
		  "track the peak number of distinct keys");

	dispatch_map_release(&map, 0, 19);
	check(is_writer(&map, 0, false, 1, 20, 0), "BEGIN position cannot retire a writer");
	dispatch_map_release(&map, 0, 20);
	check(is_writer(&map, 7, false, 2, 30, 1),
		  "releasing the older writer preserves its replacement");
	bool olderGone = dispatch_map_find(&map, 0, false) == NULL &&
					 dispatch_map_find(&map, 7, true) == NULL &&
					 map.workers[0].head == NULL && map.workers[0].tail == NULL;
	dispatch_map_release(&map, 1, 30);
	bool firstGone = dispatch_map_find(&map, 7, false) == NULL &&
					 is_writer(&map, 9, false, 3, 40, 1) && map.workers[1].head != NULL &&
					 map.workers[1].head == map.workers[1].tail &&
					 map.workers[1].head->seq == 3;
	dispatch_map_release(&map, 1, 40);
	check(map.count == 0, "publishing all workers empties the writer map");
	check(olderGone && firstGone, "release removes exactly the committed queue prefix");
	check(map.peak == 4 && map.workers[1].head == NULL && map.workers[1].tail == NULL,
		  "draining the queues preserves the peak");
	dispatch_map_free(&map);
}


static void
test_readers(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	SpoolIndexRecord first = { .seq = 1, .endLSN = 10, .changes = 1 };
	SpoolIndexRecord write = { .seq = 2, .endLSN = 20, .changes = 1 };
	SpoolIndexRecord read1 = { .seq = 3, .endLSN = 30, .changes = 1 };
	SpoolIndexRecord read2 = { .seq = 4, .endLSN = 40, .changes = 1 };
	DispatchTableKey reader = { .oid = 17, .writer = false };
	DispatchTableKey writer = { .oid = 17, .writer = true };

	set_keys(keys, &first, NULL, 0, &reader);
	check(dispatch_map_add(&map, &first, 1, keys), "queue a reader without a writer");
	bool noWriter = dispatch_map_find(&map, 17, true) == NULL;
	check(map.workers[1].head != NULL && map.workers[1].head->changes == 1,
		  "a reader still contributes to its worker's load");

	set_keys(keys, &write, NULL, 0, &writer);
	check(dispatch_map_add(&map, &write, 0, keys), "record table writer");
	set_keys(keys, &read1, NULL, 0, &reader);
	check(dispatch_map_add(&map, &read1, 1, keys), "queue the first table reader");
	bool firstPreserved = is_writer(&map, 17, true, 2, 20, 0);
	set_keys(keys, &read2, NULL, 0, &reader);
	check(dispatch_map_add(&map, &read2, 2, keys), "queue the second table reader");
	check(noWriter && firstPreserved && is_writer(&map, 17, true, 2, 20, 0),
		  "table readers keep the last table writer");

	dispatch_map_release(&map, 0, 20);
	check(dispatch_map_find(&map, 17, true) == NULL && map.workers[1].head != NULL &&
		  map.workers[2].head != NULL,
		  "pending readers have no dependency on each other");
	dispatch_map_free(&map);
}


static void
test_replay(DispatchKeys *keys)
{
	DispatchMap live = { 0 };
	DispatchMap rebuilt = { 0 };
	const uint64_t watermark = 10;
	const uint64_t progress[] = { 0, 30 };
	const struct
	{
		SpoolIndexRecord txn;
		unsigned int worker;
		uint64_t row;
		DispatchTableKey table;
	}
	records[] = {
		{
			{ .seq = 1, .endLSN = 10, .changes = 1 }, 1, 1, { 11, true }
		},
		{
			{ .seq = 2, .endLSN = 20, .changes = 1 }, 0, 2, { 21, true }
		},
		{
			{ .seq = 3, .endLSN = 30, .changes = 1 }, 1, 3, { 31, true }
		},
		{
			{ .seq = 4, .endLSN = 40, .changes = 1 }, 0, 2, { 21, false }
		},
		{
			{ .seq = 5, .endLSN = 50, .changes = 1 }, 1, 5, { 51, true }
		}
	};

	set_keys(keys, &records[0].txn, &records[0].row, 1, &records[0].table);
	check(dispatch_map_replay(&rebuilt, &records[0].txn, 1, keys, watermark, 0) &&
		  rebuilt.count == 0 && rebuilt.workers[1].head == NULL,
		  "replay ignores the prefix at the watermark");

	for (size_t i = 0; i < sizeof(records) / sizeof(records[0]); i++)
	{
		unsigned int worker = records[i].worker;
		set_keys(keys, &records[i].txn, &records[i].row, 1, &records[i].table);
		check(dispatch_map_add(&live, &records[i].txn, worker, keys), "record live work");
		check(dispatch_map_replay(&rebuilt, &records[i].txn, worker, keys, watermark,
								  progress[worker]),
			  "replay recorded work on its worker");
	}
	dispatch_map_release(&live, 1, progress[1]);

	const DispatchMap *maps[] = { &live, &rebuilt };
	for (size_t i = 0; i < sizeof(maps) / sizeof(maps[0]); i++)
	{
		const DispatchMap *map = maps[i];
		check(map->count == 4, "rebuild keeps only the keys of uncommitted assignments");
		check(is_writer(map, 2, false, 4, 40, 0) && is_writer(map, 21, true, 2, 20, 0) &&
			  is_writer(map, 5, false, 5, 50, 1) && is_writer(map, 51, true, 5, 50, 1),
			  "replay and live dispatch agree on every pending writer");
		check(map->workers[0].head != NULL && map->workers[0].head->seq == 2 &&
			  map->workers[0].head->next != NULL && map->workers[0].head->next->seq ==
			  4 &&
			  map->workers[1].head != NULL && map->workers[1].head->seq == 5 &&
			  map->workers[1].head == map->workers[1].tail,
			  "replay and live dispatch keep only the uncommitted queue entries");
	}
	dispatch_map_free(&live);
	dispatch_map_free(&rebuilt);
}


static void
test_barrier(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	SpoolIndexRecord before = { .seq = 1, .endLSN = 10, .changes = 1 };
	SpoolIndexRecord barrier = { .seq = 2, .endLSN = 20, .changes = 2 };
	SpoolIndexRecord after = { .seq = 3, .endLSN = 30, .changes = 1 };
	DispatchTableKey table = { .oid = 13, .writer = true };

	set_keys(keys, &before, (uint64_t[]) { 3 }, 1, NULL);
	check(dispatch_map_add(&map, &before, 0, keys), "record work before the barrier");
	set_keys(keys, &barrier, (uint64_t[]) { 8 }, 1, &table);
	keys->barrier = BARRIER_TRUNCATE;
	check(dispatch_map_add(&map, &barrier, 1, keys) && map.count == 1 &&
		  is_writer(&map, 3, false, 1, 10, 0) && map.workers[1].head != NULL &&
		  map.workers[1].head->changes == 2, "a barrier queues work without writer keys");

	dispatch_map_clear(&map);
	check(map.count == 0 && dispatch_map_find(&map, 3, false) == NULL && map.peak == 1 &&
		  map.workers[0].head != NULL && map.workers[1].head != NULL,
		  "barrier reset clears writers and preserves queue work and peak");
	set_keys(keys, &after, (uint64_t[]) { 3 }, 1, NULL);
	check(dispatch_map_add(&map, &after, 1, keys), "reuse a key after a barrier reset");
	dispatch_map_release(&map, 0, 10);
	dispatch_map_release(&map, 1, 20);
	check(map.workers[0].head == NULL && map.workers[1].head != NULL &&
		  map.workers[1].head->seq == 3 && is_writer(&map, 3, false, 3, 30, 1),
		  "retiring pre-reset work preserves the new writer");
	dispatch_map_free(&map);
}


int
main(void)
{
	DispatchKeys keys = { 0 };
	dispatch_keys_init(&keys);
	test_release(&keys);
	test_readers(&keys);
	test_replay(&keys);
	test_barrier(&keys);
	dispatch_keys_free(&keys);
	puts("PASS: map");
	return 0;
}
