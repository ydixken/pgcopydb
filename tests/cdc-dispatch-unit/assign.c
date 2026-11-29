#include <stdio.h>
#include <stdlib.h>

#include "ld_dispatch.h"
#include "ld_shared.h"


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
set_keys(DispatchKeys *keys, const uint64_t *rows, size_t count,
		 const DispatchTableKey *table)
{
	resetPQExpBuffer(&keys->rows);
	resetPQExpBuffer(&keys->tables);
	if (count != 0)
	{
		appendBinaryPQExpBuffer(&keys->rows, (const char *) rows, count * sizeof(*rows));
	}
	if (table != NULL)
	{
		appendBinaryPQExpBuffer(&keys->tables, (const char *) table, sizeof(*table));
	}
	check(!PQExpBufferBroken(&keys->rows) && !PQExpBufferBroken(&keys->tables),
		  "allocate assignment fixture keys");
}


static void
add(DispatchMap *map, DispatchKeys *keys, unsigned int worker,
	uint64_t seq, uint64_t changes, const uint64_t *rows, size_t count,
	const DispatchTableKey *table)
{
	SpoolIndexRecord txn = { .seq = seq, .endLSN = seq * 100, .changes = changes };
	set_keys(keys, rows, count, table);
	keys->changes = changes;
	check(dispatch_map_add(map, &txn, worker, keys), "record assignment fixture");
}


static void
test_cold_load(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[3] = { 0 };
	DispatchAssignment assignment = { 0 };
	SpoolIndexRecord next = { .seq = 5, .endLSN = 500, .changes = 1 };

	set_keys(keys, NULL, 0, NULL);
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 0 && assignment.waitCount == 0,
		  "idle workers tie at the lowest worker number");

	add(&map, keys, 0, 1, 2, NULL, 0, NULL);
	add(&map, keys, 0, 2, 2, NULL, 0, NULL);
	add(&map, keys, 1, 3, 10, NULL, 0, NULL);
	add(&map, keys, 2, 4, 8, NULL, 0, NULL);
	keys->changes = next.changes;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 0 && assignment.waitCount == 0,
		  "cold choice measures queued rows instead of transaction count");

	workers[2].progress = 400;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 2 && assignment.waitCount == 0,
		  "cold choice excludes committed rows before queue release");
	dispatch_map_free(&map);
}


static void
test_probe_keys(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[3] = { 0 };
	DispatchAssignment assignment = { 0 };
	const struct
	{
		uint64_t rows[2];
		size_t count;
		unsigned int owner;
	}
	stream[] = {
		{
			{ 11, 12 }, 2, 0
		},
		{
			{ 11 }, 1, 0
		},
		{
			{ 12, 13 }, 2, 0
		},
		{
			{ 12 }, 1, 0
		},
		{
			{ 11 }, 1, 0
		},
		{
			{ 51 }, 1, 1
		},
		{
			{ 51, 52 }, 2, 1
		},
		{
			{ 52 }, 1, 1
		}
	};

	/* Row keys for the probe's keyed and FULL changes, before its barrier. */
	for (size_t i = 0; i < sizeof(stream) / sizeof(stream[0]); i++)
	{
		SpoolIndexRecord txn = {
			.seq = i + 1, .endLSN = (i + 1) * 100, .changes = i == 0 ? 2 : 1
		};
		set_keys(keys, stream[i].rows, stream[i].count, NULL);
		keys->changes = txn.changes;
		check(dispatch_assign(&map, &txn, keys, workers, 3, &assignment) &&
			  assignment.worker == stream[i].owner && assignment.waitCount == 0,
			  "probe key changes follow their earlier inserts and updates");
		check(dispatch_map_add(&map, &txn, assignment.worker, keys),
			  "record probe assignment");
	}
	dispatch_map_free(&map);
}


static void
test_hot_row(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[2] = { 0 };
	DispatchAssignment assignment = { 0 };
	const uint64_t row = 77;

	add(&map, keys, 1, 1, 1, &row, 1, NULL);
	for (uint64_t seq = 2; seq <= 16; seq++)
	{
		SpoolIndexRecord txn = { .seq = seq, .endLSN = seq * 100, .changes = 1 };
		check(dispatch_assign(&map, &txn, keys, workers, 2, &assignment) &&
			  assignment.worker == 1 && assignment.waitCount == 0,
			  "one hot row stays on its owning worker");
		check(dispatch_map_add(&map, &txn, assignment.worker, keys),
			  "record hot row assignment");
	}
	dispatch_map_free(&map);
}


static void
test_waits(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[3] = { 0 };
	DispatchAssignment assignment = { 0 };
	SpoolIndexRecord next = { .seq = 7, .endLSN = 700, .changes = 13 };
	DispatchTableKey table = { .oid = 7, .writer = true };
	const uint64_t keysFromOneWriter[] = {
		21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37
	};
	const uint64_t conflictingKeys[] = {
		21, 3, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37,
		77, 4, 5
	};

	add(&map, keys, 1, 1, 17, keysFromOneWriter,
		sizeof(keysFromOneWriter) / sizeof(keysFromOneWriter[0]), NULL);
	add(&map, keys, 0, 2, 1, (uint64_t[]) { 77 }, 1, NULL);
	add(&map, keys, 1, 3, 1, (uint64_t[]) { 3 }, 1, NULL);
	add(&map, keys, 2, 4, 8, (uint64_t[]) { 4 }, 1, NULL);
	add(&map, keys, 2, 5, 8, (uint64_t[]) { 5 }, 1, NULL);
	add(&map, keys, 2, 6, 8, NULL, 0, &table);

	table.writer = false;

	/* Hash 77 stands for two different logical rows that collided. */
	set_keys(keys, conflictingKeys,
			 sizeof(conflictingKeys) / sizeof(conflictingKeys[0]), &table);
	keys->changes = next.changes;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 2,
		  "vote once per unfinished dependency, including table readers");
	check(assignment.waitCount == 2 && assignment.waits[0].worker == 0 &&
		  assignment.waits[0].endLSN == 200 && assignment.waits[1].worker == 1 &&
		  assignment.waits[1].endLSN == 300,
		  "wait on each other worker at its latest conflict including a hash collision");

	workers[0].sendingSeq = 2;
	workers[0].progress = 199;
	workers[1].progress = 300;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 2 && assignment.waitCount == 1 &&
		  assignment.waits[0].worker == 0 && assignment.waits[0].endLSN == 200,
		  "only commit end progress satisfies a dependency");

	workers[0].progress = 200;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 2 && assignment.waitCount == 0,
		  "progress at the commit end removes the wait");
	dispatch_map_free(&map);
}


static void
test_affinity_tie(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[3] = { 0 };
	DispatchAssignment assignment = { 0 };
	SpoolIndexRecord next = { .seq = 3, .endLSN = 300, .changes = 2 };

	add(&map, keys, 2, 1, 1, (uint64_t[]) { 1 }, 1, NULL);
	add(&map, keys, 1, 2, 2, (uint64_t[]) { 2 }, 1, NULL);
	set_keys(keys, (uint64_t[]) { 1, 2 }, 2, NULL);
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 1 && assignment.waitCount == 1 &&
		  assignment.waits[0].worker == 2 && assignment.waits[0].endLSN == 100,
		  "affinity ties go to the lowest worker with a dependency");
	workers[1].progress = 200;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 2 && assignment.waitCount == 0,
		  "committed dependencies lose their affinity vote");
	workers[2].progress = 100;
	check(dispatch_assign(&map, &next, keys, workers, 3, &assignment) &&
		  assignment.worker == 0 && assignment.waitCount == 0,
		  "without unfinished dependencies, return to the cold choice");
	dispatch_map_free(&map);
}


static void
test_forward_dependency(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[2] = { 0 };
	DispatchAssignment assignment = { 0 };
	SpoolIndexRecord next = { .seq = 3, .endLSN = 400, .changes = 1 };

	add(&map, keys, 1, 3, 1, (uint64_t[]) { 3 }, 1, NULL);
	workers[1].progress = 300;
	check(!dispatch_assign(&map, &next, keys, workers, 2, &assignment),
		  "a dependency must have an earlier sequence even if published");
	next.seq = 4;
	next.endLSN = 300;
	check(!dispatch_assign(&map, &next, keys, workers, 2, &assignment),
		  "a dependency must have an earlier commit end");
	dispatch_map_free(&map);
}


static void
test_row_budget(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[2] = { 0 };

	add(&map, keys, 0, 1, 35, NULL, 0, NULL);
	check(dispatch_budget_open(&map, workers, 2, 10, 5),
		  "busy worker can use unused budget of idle workers");
	add(&map, keys, 1, 2, 5, NULL, 0, NULL);
	check(!dispatch_budget_open(&map, workers, 2, 10, 5),
		  "budget closes at the total row limit before a large send");
	workers[1].sendingSeq = 2;
	check(!dispatch_budget_open(&map, workers, 2, 10, 5),
		  "an in-flight transaction at the group row limit still counts");
	workers[1].sendingSeq = 1;
	workers[0].sendingSeq = 2;
	check(!dispatch_budget_open(&map, workers, 2, 10, 5),
		  "a sending marker must identify the exact oversized transaction and its owner");
	workers[1].sendingSeq = 0;
	workers[0].sendingSeq = 1;
	check(dispatch_budget_open(&map, workers, 2, 10, 5),
		  "a worker sending its oversized transaction frees budget for idle workers");
	add(&map, keys, 0, 3, 40, NULL, 0, NULL);
	check(!dispatch_budget_open(&map, workers, 2, 10, 5),
		  "a queued oversized transaction still counts behind an in-flight large one");
	workers[0].progress = 300;
	check(dispatch_budget_open(&map, workers, 2, 10, 5),
		  "committed rows stop consuming budget before queue release");
	add(&map, keys, 0, 4, UINT64_MAX, NULL, 0, NULL);
	check(!dispatch_budget_open(&map, workers, 2, 10, 5),
		  "oversized queued row counts cannot wrap the budget open");
	dispatch_map_free(&map);
}


static void
test_transaction_budget(DispatchKeys *keys)
{
	DispatchMap map = { 0 };
	FollowWorkerProgress workers[2] = { 0 };

	for (uint64_t seq = 1; seq <= 7; seq++)
	{
		add(&map, keys, 0, seq, seq == 1 ? 6 : 1, NULL, 0, NULL);
	}
	check(dispatch_budget_open(&map, workers, 2, 1, 5),
		  "work below the total transaction limit leaves budget");
	add(&map, keys, 1, 8, 1, NULL, 0, NULL);
	check(!dispatch_budget_open(&map, workers, 2, 1, 5),
		  "budget closes at the total transaction limit");
	workers[0].progress = 99;
	check(!dispatch_budget_open(&map, workers, 2, 1, 5),
		  "work stays charged until its commit end is published");
	workers[0].sendingSeq = 1;
	check(dispatch_budget_open(&map, workers, 2, 1, 5),
		  "a worker sending its oversized transaction frees a transaction slot");
	workers[0].sendingSeq = 0;
	workers[0].progress = 100;
	check(dispatch_budget_open(&map, workers, 2, 1, 5),
		  "publishing the commit end frees a transaction slot");
	dispatch_map_free(&map);
}


int
main(void)
{
	DispatchKeys keys = { 0 };
	dispatch_keys_init(&keys);
	test_cold_load(&keys);
	test_probe_keys(&keys);
	test_hot_row(&keys);
	test_waits(&keys);
	test_affinity_tie(&keys);
	test_forward_dependency(&keys);
	puts("PASS: assign");
	test_row_budget(&keys);
	test_transaction_budget(&keys);
	puts("PASS: budget");
	dispatch_keys_free(&keys);
	return 0;
}
