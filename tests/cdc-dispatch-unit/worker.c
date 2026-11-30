#include <stdio.h>
#include <stdlib.h>

#include "ld_worker.h"


int
main(void)
{
	const struct
	{
		const char *description;
		WorkerDecision state;
		WorkerAction action;
	}
	cases[] = {
		{
			"stop leaves an open group uncommitted",
			{ .stopping = true, .go = true, .groupOpen = true, .want = 500 },
			WORKER_STOP
		},
		{
			"a worker sends nothing before go",
			{ .hasRecord = true, .endLSN = 300 },
			WORKER_IDLE
		},
		{
			"skip compares commit LSN with the origin",
			{ .go = true, .hasRecord = true, .seq = 3, .endLSN = 300, .origin = 200 },
			WORKER_SEND
		},
		{
			"skip another worker's assignment without closing the current group",
			{ .go = true, .hasRecord = true, .groupOpen = true,
			  .assignedElsewhere = true, .seq = 3, .endLSN = 300, .origin = 100 },
			WORKER_SKIP
		},
		{
			"commit an open group at its limit",
			{ .go = true, .groupOpen = true, .groupLimit = true, .hasRecord = true,
			  .endLSN = 300, .origin = 200 },
			WORKER_COMMIT
		},
		{
			"commit on a want above the last sent transaction",
			{ .go = true, .groupOpen = true, .hasRecord = true, .endLSN = 300,
			  .origin = 100, .lastSent = 200, .want = 400 },
			WORKER_FORCE_COMMIT
		},
		{
			"an already satisfied want leaves the group open",
			{ .go = true, .groupOpen = true, .hasRecord = true, .endLSN = 300,
			  .origin = 100, .want = 100 },
			WORKER_SEND
		},
		{
			"a want does not commit an empty group",
			{ .go = true, .hasRecord = true, .endLSN = 300, .origin = 100,
			  .want = 400 },
			WORKER_SEND
		},
		{
			"an idle worker commits before the age limit",
			{ .go = true, .groupOpen = true },
			WORKER_COMMIT
		},
		{
			"an idle worker with no group has nothing to commit",
			{ .go = true },
			WORKER_IDLE
		},
		{
			"commit an open group before acknowledging a hold",
			{ .go = true, .groupOpen = true, .hasRecord = true, .endLSN = 300,
			  .holdGeneration = 2, .acknowledgedHold = 1 },
			WORKER_FORCE_COMMIT
		},
		{
			"acknowledge the new hold after the group commits",
			{ .go = true, .hasRecord = true, .endLSN = 300,
			  .holdGeneration = 2, .acknowledgedHold = 1 },
			WORKER_ACK_HOLD
		},
		{
			"an acknowledged hold keeps the worker idle",
			{ .go = true, .hasRecord = true, .endLSN = 300,
			  .holdGeneration = 2, .acknowledgedHold = 2 },
			WORKER_IDLE
		},
		{
			"a finish commits an open group before moving the origin",
			{ .go = true, .groupOpen = true, .finishLSN = 250 },
			WORKER_FORCE_COMMIT
		},
		{
			"a finish still acknowledges the current hold",
			{ .holdGeneration = 2, .acknowledgedHold = 1, .finishLSN = 250 },
			WORKER_ACK_HOLD
		},
		{
			"an acknowledged hold without go can finish an empty cut",
			{ .holdGeneration = 2, .acknowledgedHold = 2, .finishLSN = 250 },
			WORKER_FINISH
		},
		{
			"a finish takes priority over sending an eligible record",
			{ .go = true, .hasRecord = true, .endLSN = 200, .finishLSN = 250 },
			WORKER_FINISH
		},
		{
			"a stop never finishes",
			{ .stopping = true, .go = true, .finishLSN = 250 },
			WORKER_STOP
		},
		{
			"clearing a hold allows sends again",
			{ .go = true, .hasRecord = true, .endLSN = 300, .acknowledgedHold = 2 },
			WORKER_SEND
		},
		{
			"skip a transaction at the flushed origin regardless of waits",
			{ .go = true, .hasRecord = true, .waiting = true, .seq = 2,
			  .endLSN = 200, .origin = 200 },
			WORKER_SKIP
		},
		{
			"skip a transaction below the flushed origin",
			{ .go = true, .hasRecord = true, .seq = 1, .endLSN = 100, .origin = 200 },
			WORKER_SKIP
		},
		{
			"commit the open group at the cut before idling",
			{ .go = true, .groupOpen = true, .hasRecord = true, .endLSN = 300,
			  .origin = 100, .cut = 250 },
			WORKER_COMMIT
		},
		{
			"idle above the cut with an empty group",
			{ .go = true, .hasRecord = true, .endLSN = 300, .origin = 200, .cut = 250 },
			WORKER_IDLE
		},
		{
			"a commit at the cut is sent",
			{ .go = true, .hasRecord = true, .endLSN = 300, .origin = 200, .cut = 300 },
			WORKER_SEND
		},
		{
			"commit the open group before waiting for progress",
			{ .go = true, .groupOpen = true, .hasRecord = true, .waiting = true,
			  .endLSN = 300, .origin = 100 },
			WORKER_COMMIT
		},
		{
			"commit the normal group before sending the first barrier",
			{ .go = true, .groupOpen = true, .hasRecord = true, .barrier = true,
			  .endLSN = 300, .origin = 100 },
			WORKER_COMMIT
		},
		{
			"send consecutive barriers in the same open group",
			{ .go = true, .groupOpen = true, .hasRecord = true, .barrier = true,
			  .groupBarrier = true, .endLSN = 300, .origin = 100 },
			WORKER_SEND
		},
		{
			"skip a peer barrier without committing the current group",
			{ .go = true, .groupOpen = true, .hasRecord = true, .barrier = true,
			  .assignedElsewhere = true, .endLSN = 300, .origin = 100 },
			WORKER_SKIP
		},
		{
			"wait for unmet progress with no group open",
			{ .go = true, .hasRecord = true, .waiting = true, .endLSN = 300,
			  .origin = 200 },
			WORKER_WAIT
		}
	};

	for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++)
	{
		WorkerAction action = worker_next_action(&cases[i].state);

		if (action != cases[i].action)
		{
			printf("Expected action %d, got %d\n", cases[i].action, action);
			printf("FAIL: %s\n", cases[i].description);
			return EXIT_FAILURE;
		}
	}

	puts("PASS: worker decisions");
	return EXIT_SUCCESS;
}
