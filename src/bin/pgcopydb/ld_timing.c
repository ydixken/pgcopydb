#include <fcntl.h>
#include <inttypes.h>
#include <time.h>
#include <unistd.h>

#include "env_utils.h"
#include "file_utils.h"
#include "ld_timing.h"
#include "log.h"

#define CDC_TIMING_DIR "PGCOPYDB_CDC_TIMING_DIR"
#define CDC_TIMING_MAX_BYTES (128 * 1024 * 1024)

void
cdc_timing_open(CdcTiming *timing, int worker)
{
	char directory[MAXPGPATH];
	char filename[MAXPGPATH];
	pid_t pid = getpid();

	if (!env_exists(CDC_TIMING_DIR))
	{
		return;
	}
	if (!get_env_copy(CDC_TIMING_DIR, directory, sizeof(directory)) ||
		directory[0] != '/')
	{
		log_warn(CDC_TIMING_DIR " must name an existing absolute directory");
		return;
	}
	int len = worker < 0
			  ? sformat(filename, sizeof(filename), "%s/dispatcher-%d.tsv", directory,
						pid)
			  : sformat(filename, sizeof(filename), "%s/worker-%d-%d.tsv", directory,
						worker, pid);
	if (len < 0 || len >= sizeof(filename))
	{
		return;
	}
	timing->file = fopen_with_umask(filename, "w", O_CREAT | O_WRONLY | O_EXCL |
									O_CLOEXEC, 0600);
	if (timing->file != NULL &&
		fformat(timing->file, "g19-v1\t%s\t%d\t%d\n",
				worker < 0 ? "dispatcher" : "worker", worker < 0 ? 0 : worker, pid) < 0)
	{
		cdc_timing_close(timing, false);
	}
}


/* Workers and the dispatcher need timestamps on the same clock. */
uint64_t
cdc_timing_now(CdcTiming *timing)
{
	struct timespec now;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
	{
		cdc_timing_close(timing, false);
		return 0;
	}
	return (uint64_t) now.tv_sec * 1000000 + now.tv_nsec / 1000;
}


void
cdc_timing_span(CdcTiming *timing, const char *event, uint64_t start)
{
	uint64_t end = cdc_timing_now(timing);
	if (timing->file == NULL)
	{
		return;
	}
	int len = fformat(timing->file, "%s\t%" PRIu64 "\t%" PRIu64 "\n", event, start, end);
	if (len < 0 || (timing->bytes += len) > CDC_TIMING_MAX_BYTES)
	{
		cdc_timing_close(timing, false);
	}
}


void
cdc_timing_close(CdcTiming *timing, bool complete)
{
	if (timing->file == NULL)
	{
		return;
	}
	if (complete && !ferror(timing->file) && fflush(timing->file) == 0)
	{
		complete = fputs("done\n", timing->file) >= 0;
	}
	else
	{
		complete = false;
	}
	if (fclose(timing->file) != 0 || !complete)
	{
		log_warn("Incomplete CDC timing trace for process %d", getpid());
	}
	timing->file = NULL;
}
