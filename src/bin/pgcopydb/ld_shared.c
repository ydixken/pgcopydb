#include <inttypes.h>
#include <sys/mman.h>
#include <unistd.h>

#include "postgres_fe.h"

#include "ld_shared.h"
#include "log.h"
#include "signals.h"


FollowShared *
shared_create(void)
{
	/* An atomic implemented by a process-local lock cannot protect this map. */
	if (!__atomic_always_lock_free(sizeof(uint64_t), NULL))
	{
		log_error("Parallel follow requires lock-free 64-bit atomics");
		return NULL;
	}

	FollowShared *shared = mmap(NULL, sizeof(*shared), PROT_READ | PROT_WRITE,
								MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	if (shared == MAP_FAILED)
	{
		log_error("Failed to map shared follow progress: %m");
		return NULL;
	}

	return shared;
}


bool
shared_destroy(FollowShared *shared)
{
	if (munmap(shared, sizeof(*shared)) != 0)
	{
		log_error("Failed to unmap shared follow progress: %m");
		return false;
	}

	return true;
}


uint64_t
shared_load(const uint64_t *field)
{
	return __atomic_load_n(field, __ATOMIC_ACQUIRE);
}


void
shared_store(uint64_t *field, uint64_t value)
{
	__atomic_store_n(field, value, __ATOMIC_RELEASE);
}


/* Only the worker that owns this origin publishes its progress. */
bool
shared_publish(FollowWorkerProgress *worker, uint64_t progress)
{
	uint64_t previous = shared_load(&worker->progress);

	if (progress < previous)
	{
		log_error("Worker progress fell from %" PRIu64 " to %" PRIu64,
				  previous, progress);
		return false;
	}

	shared_store(&worker->progress, progress);
	return true;
}


void
shared_raise_want(FollowWorkerProgress *worker, uint64_t want)
{
	uint64_t previous = shared_load(&worker->want);

	while (previous < want)
	{
		if (__atomic_compare_exchange_n(&worker->want, &previous, want, false,
										__ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
		{
			return;
		}
	}
}


bool
shared_wait(const FollowShared *shared, const uint64_t *field,
			uint64_t atLeast, pid_t parent)
{
	while (!shared_load(&shared->stop) &&
		   !asked_to_stop && !asked_to_stop_fast && !asked_to_quit)
	{
		if (getppid() != parent)
		{
			log_error("Parent process %d exited while waiting for follow progress",
					  parent);
			return false;
		}

		if (shared_load(field) >= atLeast)
		{
			return true;
		}

		pg_usleep(1000L);
	}

	return false;
}
