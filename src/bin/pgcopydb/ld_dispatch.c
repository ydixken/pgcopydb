#include <dirent.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include "postgres.h"
#include "postgres_fe.h"

#include "ld_dispatch.h"
#include "ld_stream.h"
#include "ld_timing.h"
#include "log.h"
#include "signals.h"
#include "string_utils.h"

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

	/* Barriers are ordered globally, so only charge their queue work. */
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


static DispatchMapKey
dispatch_key_at(const DispatchKeys *keys, size_t rowCount, size_t i)
{
	if (i < rowCount)
	{
		uint64_t hash;
		memcpy(&hash, keys->rows.data + i * sizeof(hash), sizeof(hash)); /* IGNORE-BANNED */
		return (DispatchMapKey) {
				   hash, false
		};
	}
	DispatchTableKey table;
	const char *data = keys->tables.data + (i - rowCount) * sizeof(table);
	memcpy(&table, data, sizeof(table)); /* IGNORE-BANNED */
	return (DispatchMapKey) {
			   table.oid, true
	};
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
		DispatchMapEntry *entry = dispatch_map_entry(map, dispatch_key_at(keys, rowCount,
																		  i));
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


static bool
dispatch_path(char *path, const char *dirname, uint64_t segment, const char *suffix)
{
	if (sformat(path, MAXPGPATH, "%s/%016" PRIX64 "%s",
				dirname, segment, suffix) >= MAXPGPATH)
	{
		log_error("Assignment log file name in \"%s\" is too long", dirname);
		return false;
	}
	return true;
}


/* Read only the bytes of the requested record, even while an append is in flight. */
static bool
dispatch_read_record(const DispatchLogReader *reader, SpoolAssignmentRecord *record,
					 SpoolFrameStatus *status, uint64_t *readSize, size_t *recordSize)
{
	char bytes[SPOOL_ASSIGNMENT_RECORD_MAX];
	if (!spool_pread(reader->fd, reader->filename, bytes, SPOOL_ASSIGNMENT_HEADER_SIZE,
					 reader->offset, readSize))
	{
		return false;
	}

	*status = spool_assignment_decode(bytes, *readSize, record, recordSize);
	if (*status != SPOOL_FRAME_SHORT || *recordSize == 0)
	{
		return true;
	}

	uint64_t rest;
	if (!spool_pread(reader->fd, reader->filename, bytes + *readSize,
					 *recordSize - *readSize, reader->offset + *readSize, &rest))
	{
		return false;
	}
	*readSize += rest;
	*status = spool_assignment_decode(bytes, *readSize, record, recordSize);

	return true;
}


bool
dispatch_log_open(DispatchLogReader *reader, const char *dirname, uint64_t segment)
{
	*reader = (DispatchLogReader) {
		.fd = -1, .nextSeq = segment
	};
	return segment > 0 && dispatch_path(reader->filename, dirname, segment, ".asg");
}


void
dispatch_log_close(DispatchLogReader *reader)
{
	if (reader->fd >= 0)
	{
		(void) close(reader->fd);
		reader->fd = -1;
	}
}


bool
dispatch_log_next(DispatchLogReader *reader, uint64_t publishedSeq,
				  SpoolAssignmentRecord *record, bool *found)
{
	*found = false;
	if (reader->nextSeq > publishedSeq)
	{
		return true;
	}

	if (reader->fd < 0)
	{
		reader->fd = open(reader->filename, O_RDONLY);
		if (reader->fd < 0)
		{
			if (errno == ENOENT)
			{
				return true;
			}
			log_error("Failed to open assignment log \"%s\": %m", reader->filename);
			return false;
		}
	}

	SpoolAssignmentRecord next;
	SpoolFrameStatus status;
	uint64_t readSize;
	size_t recordSize;
	if (!dispatch_read_record(reader, &next, &status, &readSize, &recordSize))
	{
		return false;
	}
	if (readSize == 0)
	{
		return true;
	}
	if (status != SPOOL_FRAME_OK ||
		(reader->offset == 0 ? next.seq < reader->nextSeq : next.seq != reader->nextSeq))
	{
		log_error("Invalid published assignment in \"%s\" at offset %" PRIu64,
				  reader->filename, reader->offset);
		return false;
	}
	if (next.seq <= publishedSeq)
	{
		reader->offset += recordSize;
		reader->nextSeq = next.seq + 1;
		*record = next;
		*found = true;
	}
	return true;
}


static bool
dispatch_sync(const DispatchRunOptions *options, int fd, const char *path,
			  bool directory, uint64_t length)
{
	bool synced = options->sync == NULL ? fsync(fd) == 0 :
				  options->sync(path, fd, options->syncContext);
	if (!synced)
	{
		log_error("Failed to sync assignment log %s \"%s\": %m",
				  directory ? "directory" : "file", path);
		return false;
	}

	if (directory)
	{
		log_debug("Synced spool directory \"%s\"", path);
	}
	else
	{
		log_debug("Synced spool file \"%s\" at %" PRIu64 " bytes", path, length);
	}
	return true;
}


static bool
dispatch_sync_directory(const DispatchRunOptions *options)
{
	int fd = open(options->dirname, O_RDONLY | O_DIRECTORY);
	if (fd < 0)
	{
		log_error("Failed to open assignment log directory \"%s\": %m", options->dirname);
		return false;
	}
	bool synced = dispatch_sync(options, fd, options->dirname, true, 0);
	(void) close(fd);
	return synced;
}


typedef struct DispatchRecovery
{
	uint64_t firstSeq;
	uint64_t lastSeq;
	uint64_t lastLSN;
	uint64_t workerEnd[MAX_WAL_WORKERS];
	unsigned int barrierWorker;
} DispatchRecovery;


static bool
dispatch_read_index(int fd, const char *path, uint64_t segment, uint64_t seq,
					SpoolIndexRecord *record)
{
	char bytes[SPOOL_INDEX_RECORD_SIZE];
	uint64_t readSize;
	if (seq < segment || seq - segment > INT64_MAX / sizeof(bytes) ||
		!spool_pread(fd, path, bytes, sizeof(bytes), (seq - segment) * sizeof(bytes),
					 &readSize))
	{
		return false;
	}
	if (!spool_index_decode(bytes, readSize, record) || record->seq != seq)
	{
		log_error("Missing index record %" PRIu64 " in \"%s\" for assignment log", seq,
				  path);
		return false;
	}
	return true;
}


static bool
dispatch_recover_records(const DispatchRunOptions *options, uint64_t watermark,
						 uint64_t segment,
						 DispatchLogReader *reader, int indexFd, const char *indexPath,
						 DispatchRecovery *recovery, bool *torn)
{
	*torn = false;
	for (;;)
	{
		SpoolAssignmentRecord record;
		SpoolFrameStatus status;
		uint64_t readSize;
		size_t recordSize;
		if (!dispatch_read_record(reader, &record, &status, &readSize, &recordSize))
		{
			return false;
		}
		if (status == SPOOL_FRAME_SHORT)
		{
			*torn = readSize > 0;
			return true;
		}

		SpoolIndexRecord index;
		if (status != SPOOL_FRAME_OK ||
			record.worker >= options->workerCount ||
			record.endLSN <= recovery->lastLSN ||
			record.seq < segment ||
			(recovery->lastSeq > 0 && record.seq != recovery->lastSeq + 1) ||
			!dispatch_read_index(indexFd, indexPath, segment, record.seq, &index) ||
			record.endLSN != index.endLSN)
		{
			break;
		}
		if (reader->offset == 0 && record.seq > segment &&
			(!dispatch_read_index(indexFd, indexPath, segment, record.seq - 1, &index) ||
			 index.endLSN > watermark))
		{
			break;
		}
		for (unsigned int i = 0; i < record.waitCount; i++)
		{
			const SpoolAssignmentWait *wait = &record.waits[i];
			if (wait->worker >= options->workerCount ||
				wait->endLSN > Max(watermark, recovery->workerEnd[wait->worker]))
			{
				log_error("Invalid wait in assignment %" PRIu64, record.seq);
				return false;
			}
		}
		if (recovery->firstSeq == 0)
		{
			recovery->firstSeq = record.seq;
		}
		recovery->lastSeq = record.seq;
		recovery->lastLSN = record.endLSN;
		recovery->workerEnd[record.worker] = record.endLSN;
		recovery->barrierWorker = record.barrier ? record.worker : options->workerCount;
		reader->offset += recordSize;
	}

	log_error("Invalid assignment in \"%s\" at offset %" PRIu64,
			  reader->filename, reader->offset);
	return false;
}


static bool
dispatch_pruned_log(const DispatchRunOptions *options, uint64_t watermark,
					uint64_t segment, DispatchLogReader *log)
{
	SpoolReader retained = { 0 };
	bool opened = spool_reader_open_before(&retained, options->dirname, watermark,
										   options->readBeforeSeq, true, UINT64_MAX);
	uint64_t first = retained.segment;
	bool covered = opened && !retained.missingPrefix && retained.indexFd >= 0 &&
				   segment < first;
	spool_reader_close(&retained);
	if (!covered)
	{
		return false;
	}

	uint64_t previous = 0;
	uint64_t previousLSN = 0;
	for (;;)
	{
		SpoolAssignmentRecord record;
		SpoolFrameStatus status;
		uint64_t bytes;
		size_t size;
		if (!dispatch_read_record(log, &record, &status, &bytes, &size))
		{
			return false;
		}
		if (bytes == 0)
		{
			return true;
		}
		if (status != SPOOL_FRAME_OK || record.seq < segment || record.seq >= first ||
			(previous > 0 && record.seq != previous + 1) ||
			record.worker >= options->workerCount || record.endLSN <= previousLSN ||
			record.endLSN > watermark)
		{
			return false;
		}
		previous = record.seq;
		previousLSN = record.endLSN;
		log->offset += size;
	}
}


static bool
dispatch_recover_file(const DispatchRunOptions *options, uint64_t watermark,
					  uint64_t segment, bool lastFile, bool repair,
					  DispatchRecovery *recovery)
{
	DispatchLogReader reader;
	char indexPath[MAXPGPATH];
	if (!dispatch_log_open(&reader, options->dirname, segment) ||
		!dispatch_path(indexPath, options->dirname, segment, ".idx"))
	{
		return false;
	}

	reader.fd = open(reader.filename, repair ? O_RDWR : O_RDONLY);
	int indexFd = open(indexPath, O_RDONLY);
	if (reader.fd >= 0 && indexFd < 0 && errno == ENOENT)
	{
		/* Index-first cleanup can leave a sidecar of an already proved prefix. */
		bool pruned = dispatch_pruned_log(options, watermark, segment, &reader);
		dispatch_log_close(&reader);
		if (!pruned)
		{
			log_error("Missing required index \"%s\" for assignment log", indexPath);
		}
		return pruned;
	}
	if (reader.fd < 0 || indexFd < 0)
	{
		log_error("Failed to open assignment log \"%s\" or its index: %m",
				  reader.filename);
		dispatch_log_close(&reader);
		if (indexFd >= 0)
		{
			(void) close(indexFd);
		}
		return false;
	}

	bool torn;
	bool ok = dispatch_recover_records(options, watermark, segment, &reader,
									   indexFd, indexPath, recovery, &torn);
	if (ok && torn && !lastFile)
	{
		log_error("Incomplete assignment before a later file in \"%s\"", reader.filename);
		ok = false;
	}
	if (ok && repair && torn && ftruncate(reader.fd, (off_t) reader.offset) != 0)
	{
		log_error("Failed to truncate assignment log \"%s\": %m", reader.filename);
		ok = false;
	}
	if (ok && repair)
	{
		ok = dispatch_sync(options, reader.fd, reader.filename, false, reader.offset);
	}
	(void) close(indexFd);
	dispatch_log_close(&reader);
	return ok;
}


static int
dispatch_log_file(const struct dirent *entry)
{
	const char *name = entry->d_name;
	return strlen(name) == 20 && strcmp(name + 16, ".asg") == 0 &&
		   strspn(name, "0123456789ABCDEF") == 16;
}


static int
dispatch_file_order(const struct dirent **a, const struct dirent **b)
{
	return strcmp((*a)->d_name, (*b)->d_name);
}


static bool
dispatch_recover(const DispatchRunOptions *options, uint64_t watermark,
				 bool repair, DispatchRecovery *recovery)
{
	struct dirent **files;
	int count = scandir(options->dirname, &files, dispatch_log_file, dispatch_file_order);
	if (count < 0)
	{
		log_error("Failed to scan assignment log directory \"%s\": %m", options->dirname);
		return false;
	}

	/* scandir uses libc allocation, so bypass pgcopydb's GC_free macro. */
	bool ok = true;
	for (int i = 0; i < count; i++)
	{
		uint64_t segment = strtoull(files[i]->d_name, NULL, 16);
		if (ok)
		{
			ok = dispatch_recover_file(options, watermark, segment, i == count - 1,
									   repair, recovery);
		}
		(free) (files[i]);
	}
	(free) (files);

	/* A file created before the previous process died may still lack a durable name. */
	return ok && (!repair || count == 0 || dispatch_sync_directory(options));
}


/* At startup, only workers' settled origins can prove a recovered commit. */
bool
dispatch_checkpoint_bound(const char *dirname, uint64_t watermark,
						  unsigned int workerCount, uint64_t *assignedSeq)
{
	DispatchRunOptions options = { .dirname = dirname, .workerCount = workerCount };
	DispatchRecovery recovery = { .barrierWorker = workerCount };
	if (!dispatch_recover(&options, watermark, false, &recovery))
	{
		return false;
	}
	*assignedSeq = recovery.lastSeq;
	return true;
}


#define DISPATCH_BATCH_MAX 256

typedef enum
{
	DISPATCH_BUDGET,
	DISPATCH_BARRIER,
	DISPATCH_EMPTY,
	DISPATCH_CUT,
	DISPATCH_WAIT_COUNT
} DispatchWaitReason;

typedef struct DispatchRelation
{
	uint32_t oid;
	uint64_t recordOffset;
	RelationClass class;
	bool stored;
	uint64_t writers;
	UT_hash_handle hh;
} DispatchRelation;

typedef struct DispatchState
{
	const DispatchRunOptions *options;
	pid_t parent;
	SpoolReader reader;
	bool hasRecord;
	StreamContext context;
	DispatchMap map;
	DispatchKeys keys;
	DispatchKeyExtractor extractor;
	DispatchRelation *relations;
	FollowWorkerProgress workers[MAX_WAL_WORKERS];
	uint64_t publishedSeq;
	uint64_t watermark;
	uint64_t indexedLSN;
	SpoolSegment log;
	bool fresh;
	uint64_t segment;
	uint64_t batchLast;
	size_t batchSize;
	unsigned int batchCount;
	char batch[DISPATCH_BATCH_MAX * SPOOL_ASSIGNMENT_RECORD_MAX];
	double waitSeconds[DISPATCH_WAIT_COUNT];
	CdcTiming timing;
	uint64_t syncCount;
	double syncSeconds;
	uint64_t directorySyncCount;
	double directorySyncSeconds;
} DispatchState;


static bool
dispatch_open_log(DispatchState *state, uint64_t segment)
{
	SpoolSegment *log = &state->log;
	(void) close(log->fd);
	*log = (SpoolSegment) {
		.fd = -1
	};
	if (!dispatch_path(log->filename, state->options->dirname, segment, ".asg"))
	{
		return false;
	}

	log->fd = open(log->filename, O_WRONLY | O_APPEND | O_CREAT | O_EXCL, 0600);
	state->fresh = log->fd >= 0;
	if (!state->fresh && errno == EEXIST)
	{
		log->fd = open(log->filename, O_WRONLY | O_APPEND);
	}
	if (log->fd < 0)
	{
		log_error("Failed to open assignment log \"%s\": %m", log->filename);
		return false;
	}
	if (!state->fresh)
	{
		struct stat st;
		if (fstat(log->fd, &st) != 0)
		{
			log_error("Failed to stat assignment log \"%s\": %m", log->filename);
			return false;
		}
		log->size = st.st_size;
	}
	state->segment = segment;
	return true;
}


static double
dispatch_elapsed(instr_time start)
{
	instr_time elapsed;
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, start);
	return INSTR_TIME_GET_DOUBLE(elapsed);
}


static bool
dispatch_flush(DispatchState *state)
{
	if (state->batchCount == 0)
	{
		return true;
	}

	SpoolSegment *log = &state->log;
	const DispatchRunOptions *options = state->options;
	if (!spool_write(log, state->batch, state->batchSize))
	{
		return false;
	}

	instr_time start;
	INSTR_TIME_SET_CURRENT(start);
	if (!dispatch_sync(options, log->fd, log->filename, false, log->size))
	{
		return false;
	}
	state->syncCount++;
	state->syncSeconds += dispatch_elapsed(start);

	if (state->fresh)
	{
		INSTR_TIME_SET_CURRENT(start);
		if (!dispatch_sync_directory(options))
		{
			return false;
		}
		state->directorySyncCount++;
		state->directorySyncSeconds += dispatch_elapsed(start);
		state->fresh = false;
	}

	shared_store(&options->shared->assignedSeq, state->batchLast);
	state->publishedSeq = state->batchLast;
	state->batchSize = 0;
	state->batchCount = 0;
	return true;
}


static bool
dispatch_append(DispatchState *state, const SpoolAssignmentRecord *record)
{
	uint64_t segment = state->reader.segment;
	if (state->segment != segment &&
		(!dispatch_flush(state) || !dispatch_open_log(state, segment)))
	{
		return false;
	}
	size_t size = spool_assignment_encode(record, state->batch + state->batchSize);
	if (size == 0)
	{
		log_error("Invalid assignment for transaction %" PRIu64, record->seq);
		return false;
	}
	state->batchSize += size;
	state->batchCount++;
	state->batchLast = record->seq;
	return true;
}


static bool
dispatch_stopping(const DispatchState *state)
{
	return shared_load(&state->options->shared->stop) ||
		   asked_to_stop || asked_to_stop_fast || asked_to_quit;
}


static bool
dispatch_timing_finished(const DispatchState *state)
{
	const FollowShared *shared = state->options->shared;
	if (getppid() != state->parent || get_current_signal(0) != 0 ||
		shared_load(&shared->stop) == 0 || shared_load(&shared->finishLSN) == 0)
	{
		return false;
	}
	for (unsigned int worker = 0; worker < state->options->workerCount; worker++)
	{
		if (shared_load(&shared->workers[worker].finished) == 0)
		{
			return false;
		}
	}
	return true;
}


static bool
dispatch_pause(DispatchState *state, DispatchWaitReason reason)
{
	static const char *const events[DISPATCH_WAIT_COUNT] = {
		[DISPATCH_BUDGET] = "wait\tbudget",
		[DISPATCH_BARRIER] = "wait\tbarrier",
		[DISPATCH_EMPTY] = "wait\tempty_index",
		[DISPATCH_CUT] = "wait\tcut"
	};
	if (!dispatch_flush(state))
	{
		return false;
	}
	if (getppid() != state->parent)
	{
		log_error("Parent process %d exited while dispatching", state->parent);
		return false;
	}
	if (!dispatch_stopping(state))
	{
		uint64_t waitStart = state->timing.file != NULL ? cdc_timing_now(&state->timing) :
							 0;
		instr_time start;
		INSTR_TIME_SET_CURRENT(start);
		pg_usleep(1000L);
		state->waitSeconds[reason] += dispatch_elapsed(start);
		if (state->timing.file != NULL)
		{
			cdc_timing_span(&state->timing, events[reason], waitStart);
		}
	}
	return true;
}


static void
dispatch_progress(DispatchState *state)
{
	const DispatchRunOptions *options = state->options;
	for (unsigned int worker = 0; worker < options->workerCount; worker++)
	{
		const FollowWorkerProgress *shared = &options->shared->workers[worker];
		FollowWorkerProgress *local = &state->workers[worker];
		local->progress = shared_load(&shared->progress);
		local->sendingSeq = shared_load(&shared->sendingSeq);
		dispatch_map_release(&state->map, worker, local->progress);
	}
}


static bool
dispatch_starving(const DispatchState *state)
{
	for (unsigned int worker = 0; worker < state->options->workerCount; worker++)
	{
		const DispatchTxn *head = state->map.workers[worker].head;
		if (head != NULL && head->seq > state->publishedSeq)
		{
			return true;
		}
	}
	return false;
}


static bool
dispatch_classify_relation(DispatchState *state, PgoutputRelationCache *relation,
						   bool persist, RelationClass *class)
{
	DispatchRelation *entry = NULL;
	HASH_FIND_INT(state->relations, &relation->relOid, entry);
	if (entry == NULL)
	{
		entry = (DispatchRelation *) calloc(1, sizeof(DispatchRelation));
		if (entry == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}
		entry->oid = relation->relOid;
		entry->recordOffset = UINT64_MAX;
		HASH_ADD_INT(state->relations, oid, entry);
	}

	if (entry->recordOffset != relation->spoolRecordOffset)
	{
		TargetApplyFacts facts;
		if (!facts_read(state->options->target, relation, &facts))
		{
			return false;
		}
		facts_log(relation, &facts);
		entry->recordOffset = relation->spoolRecordOffset;
		entry->class = facts_class(&facts, relation->replicaIdentity == 'f');
		entry->stored = false;
	}
	if (persist && !entry->stored)
	{
		if (!facts_store(state->options->catalog, entry->oid, entry->recordOffset,
						 entry->class, state->reader.record.endLSN))
		{
			return false;
		}
		entry->stored = true;
	}

	*class = entry->class;
	return true;
}


static bool
dispatch_classify(void *arg, PgoutputRelationCache *relation, RelationClass *class)
{
	DispatchState *state = arg;
	if (state->extractor.restoring)
	{
		return facts_lookup(state->options->catalog, relation->relOid,
							relation->spoolRecordOffset, state->watermark, class);
	}
	return dispatch_classify_relation(state, relation, true, class);
}


static void
dispatch_free_context(StreamContext *context)
{
	PgoutputRelationCache *relation = NULL;
	PgoutputRelationCache *next = NULL;
	HASH_ITER(hh, context->pgoutputRelationCache, relation, next)
	{
		pgoutput_forget_relation(context, relation->relOid);
	}
}


static bool
dispatch_start_facts(DispatchState *state)
{
	const DispatchRunOptions *options = state->options;
	SpoolRelationCursor relations;
	StreamContext context = { 0 };
	bool ok = spool_relation_cursor_open(&relations, options->dirname) &&
			  spool_relation_cursor_advance(&relations, UINT64_MAX, UINT64_MAX, &context);
	PgoutputRelationCache *relation = NULL;
	PgoutputRelationCache *next = NULL;
	HASH_ITER(hh, context.pgoutputRelationCache, relation, next)
	{
		RelationClass class;
		ok = ok && dispatch_classify_relation(state, relation, false, &class);
	}
	dispatch_free_context(&context);
	spool_relation_cursor_close(&relations);
	return ok;
}


bool
dispatch_validate_facts(const char *dirname, DatabaseCatalog *catalog,
						PGSQL *target, uint64_t watermark, uint64_t relationEnd)
{
	SpoolRelationCursor relations = { 0 };
	char path[MAXPGPATH];
	if (sformat(path, sizeof(path), "%s/" SPOOL_RELATION_LOG, dirname) >=
		(int) sizeof(path))
	{
		log_error("Relation log path in \"%s\" is too long", dirname);
		return false;
	}

	struct stat st;
	bool missing = stat(path, &st) < 0 && errno == ENOENT;
	bool ok = ((missing && (relationEnd == 0 || relationEnd == UINT64_MAX)) ||
			   spool_relation_cursor_open_before(&relations, dirname, relationEnd)) &&
			  facts_compare(catalog, target, &relations, watermark);
	spool_relation_cursor_close(&relations);
	return ok;
}


static void
dispatch_count_writers(DispatchState *state)
{
	for (size_t i = 0; i < state->keys.tables.len / sizeof(DispatchTableKey); i++)
	{
		DispatchTableKey table;
		memcpy(&table, state->keys.tables.data + i * sizeof(table), sizeof(table)); /* IGNORE-BANNED */
		DispatchRelation *relation = NULL;
		HASH_FIND_INT(state->relations, &table.oid, relation);
		if (table.writer && relation != NULL)
		{
			relation->writers++;
		}
	}
}


static void
dispatch_log_stats(DispatchState *state)
{
	struct rusage usage;
	long rssKiB = getrusage(RUSAGE_SELF, &usage) == 0 ? usage.ru_maxrss : 0;
#ifdef __APPLE__
	rssKiB /= 1024;
#endif
	log_info("Dispatcher stats: empty_index_s=%.6f budget_s=%.6f barrier_s=%.6f "
			 "cut_s=%.6f assignment_syncs=%" PRIu64 " assignment_sync_s=%.6f "
													"directory_syncs=%" PRIu64
			 " directory_sync_s=%.6f map_peak=%zu rss_kib=%ld",
			 state->waitSeconds[DISPATCH_EMPTY], state->waitSeconds[DISPATCH_BUDGET],
			 state->waitSeconds[DISPATCH_BARRIER], state->waitSeconds[DISPATCH_CUT],
			 state->syncCount, state->syncSeconds, state->directorySyncCount,
			 state->directorySyncSeconds, state->map.peak, rssKiB);

	DispatchRelation *relation = NULL;
	DispatchRelation *next = NULL;
	HASH_ITER(hh, state->relations, relation, next)
	{
		if (relation->writers > 0)
		{
			log_info("Dispatcher table writers: oid=%u transactions=%" PRIu64,
					 relation->oid, relation->writers);
		}
	}
}


static bool
dispatch_next_record(DispatchState *state, uint64_t durable, bool *available)
{
	SpoolIndexRecord *txn = &state->reader.record;
	while (!state->hasRecord && state->reader.nextSeq <= durable)
	{
		uint64_t expected = state->reader.nextSeq;
		if (!spool_reader_next(&state->reader, &state->hasRecord))
		{
			return false;
		}
		if (!state->hasRecord)
		{
			log_error("Published index is missing transaction %" PRIu64, expected);
			return false;
		}
		if (txn->seq != expected || txn->endLSN <= state->indexedLSN)
		{
			log_error("Invalid durable index order at transaction %" PRIu64, txn->seq);
			return false;
		}
		state->indexedLSN = txn->endLSN;
		state->hasRecord = txn->endLSN > state->watermark;
	}
	*available = state->hasRecord && txn->seq <= durable;
	return true;
}


static bool
dispatch_seed_relation(void *arg, uint32_t oid, uint64_t offset, bool uncertain)
{
	DispatchState *state = arg;
	return dispatch_keys_seed(&state->extractor, oid, offset, uncertain);
}


static bool
dispatch_rebuild_waits(const DispatchState *state, const SpoolAssignmentRecord *record)
{
	uint64_t waits[MAX_WAL_WORKERS] = { 0 };
	uint64_t required[MAX_WAL_WORKERS] = { 0 };
	for (unsigned int i = 0; i < record->waitCount; i++)
	{
		const SpoolAssignmentWait *wait = &record->waits[i];
		waits[wait->worker] = wait->endLSN;
	}
	if (record->barrier)
	{
		for (unsigned int i = 0; i < state->options->workerCount; i++)
		{
			const DispatchTxn *tail = state->map.workers[i].tail;
			if (tail != NULL)
			{
				required[i] = tail->endLSN;
			}
		}
	}
	else
	{
		const DispatchKeys *keys = &state->keys;
		size_t rows = keys->rows.len / sizeof(uint64_t);
		size_t count = rows + keys->tables.len / sizeof(DispatchTableKey);
		for (size_t i = 0; i < count; i++)
		{
			DispatchMapEntry *entry = dispatch_map_entry(&state->map,
														 dispatch_key_at(keys, rows, i));
			if (entry != NULL)
			{
				unsigned int worker = entry->writer.worker;
				required[worker] = Max(required[worker], entry->writer.endLSN);
			}
		}
	}
	for (unsigned int i = 0; i < state->options->workerCount; i++)
	{
		if (i != record->worker && required[i] > waits[i])
		{
			log_error("Refusing to resume: assignment %" PRIu64
					  " lacks a wait for pending work on worker %u", record->seq, i);
			return false;
		}
	}
	return true;
}


static bool
dispatch_rebuild_record(DispatchState *state, const SpoolAssignmentRecord *record,
						unsigned int *barrierWorker, uint64_t *barrierEnd,
						bool *originAssigned)
{
	const unsigned int workers = state->options->workerCount;
	const SpoolIndexRecord *txn = &state->reader.record;
	uint64_t progress = state->workers[record->worker].progress;

	if (*barrierWorker < workers &&
		(record->barrier ? record->worker != *barrierWorker :
		 *barrierEnd > state->workers[*barrierWorker].progress))
	{
		log_error(
			"Refusing to resume: assignment %" PRIu64 " crosses a recovered barrier",
			record->seq);
		return false;
	}
	if (record->endLSN <= progress)
	{
		for (unsigned int i = 0; i < record->waitCount; i++)
		{
			const SpoolAssignmentWait *wait = &record->waits[i];
			if (wait->endLSN > state->workers[wait->worker].progress)
			{
				log_error("Refusing to resume: committed assignment %" PRIu64
						  " has an unfinished dependency on worker %u", record->seq,
						  wait->worker);
				return false;
			}
		}
		if (originAssigned != NULL && record->endLSN == progress)
		{
			originAssigned[record->worker] = true;
		}
	}

	/* The recorded barrier decision survives changes to the configured row limit. */
	state->extractor.rowLimit = record->barrier ? 0 : UINT64_MAX;
	if (!dispatch_keys_read(&state->extractor, &state->reader, &state->context,
							&state->keys) || !dispatch_rebuild_waits(state, record))
	{
		return false;
	}
	if (!record->barrier && state->keys.barrier != BARRIER_NONE)
	{
		log_error("Refusing to resume: assignment %" PRIu64 " needs a barrier",
				  record->seq);
		return false;
	}
	state->keys.barrier = record->barrier ? BARRIER_RELATION : BARRIER_NONE;
	*barrierWorker = record->barrier ? record->worker : workers;
	*barrierEnd = record->endLSN;
	return dispatch_map_replay(&state->map, txn, record->worker, &state->keys,
							   state->watermark, progress);
}


static bool
dispatch_rebuild(DispatchState *state, const DispatchRecovery *recovery,
				 uint64_t durable, bool *originAssigned)
{
	SpoolReader *reader = &state->reader;
	bool available = false;
	if (reader->missingPrefix || recovery->lastSeq > durable)
	{
		log_error(
			"Refusing to resume: assignment log is missing its durable index prefix");
		return false;
	}

	/* W chooses the segment, but verify the index order through its prefix. */
	reader->after = 0;
	if (!dispatch_next_record(state, durable, &available))
	{
		return false;
	}
	uint64_t seq = available ? reader->record.seq - 1 : reader->nextSeq - 1;
	if (!facts_restore(state->options->catalog, &reader->relations, state->watermark,
					   seq, dispatch_seed_relation, state))
	{
		return false;
	}

	if (recovery->lastLSN <= state->watermark)
	{
		return true;
	}
	if (!available || reader->record.seq < recovery->firstSeq)
	{
		log_error("Recovered assignments do not start at the first transaction above W");
		return false;
	}

	DispatchLogReader log = { .fd = -1 };
	uint64_t segment = 0;
	unsigned int barrierWorker = state->options->workerCount;
	uint64_t barrierEnd = 0;
	state->extractor.restoring = true;
	bool ok = true;
	while (ok && available && reader->record.seq <= recovery->lastSeq)
	{
		if (segment != reader->segment)
		{
			dispatch_log_close(&log);
			segment = reader->segment;
			ok = dispatch_log_open(&log, reader->dirname, segment);
		}
		SpoolAssignmentRecord record;
		bool found = false;
		do {
			ok = ok && dispatch_log_next(&log, recovery->lastSeq, &record, &found);
		} while (ok && found && record.seq < reader->record.seq);
		if (!ok || !found || record.seq != reader->record.seq ||
			record.endLSN != reader->record.endLSN)
		{
			log_error("Missing recovered assignment for transaction %" PRIu64,
					  reader->record.seq);
			ok = false;
			break;
		}
		ok = dispatch_rebuild_record(state, &record, &barrierWorker, &barrierEnd,
									 originAssigned);
		state->hasRecord = false;
		if (record.seq == recovery->lastSeq)
		{
			break;
		}
		ok = ok && dispatch_next_record(state, recovery->lastSeq, &available);
	}
	dispatch_log_close(&log);
	state->extractor.rowLimit = state->options->barrierRows;
	state->extractor.restoring = false;
	return ok;
}


static bool
dispatch_drained(DispatchState *state, const uint64_t *end)
{
	uint64_t watermark = shared_load(&state->options->shared->lowWaterMark);
	for (unsigned int worker = 0; worker < state->options->workerCount; worker++)
	{
		if (end[worker] > Max(watermark, state->workers[worker].progress))
		{
			return false;
		}
	}
	return true;
}


static bool
dispatch_drain(DispatchState *state, const uint64_t *end)
{
	for (;;)
	{
		dispatch_progress(state);
		if (dispatch_stopping(state) || dispatch_drained(state, end))
		{
			return true;
		}
		if (!dispatch_pause(state, DISPATCH_BARRIER))
		{
			return false;
		}
	}
}


static bool
dispatch_choose_assignment(DispatchState *state, const uint64_t *workerEnd,
						   unsigned int barrierWorker, DispatchAssignment *assignment)
{
	unsigned int workerCount = state->options->workerCount;
	if (state->keys.barrier == BARRIER_NONE)
	{
		return dispatch_assign(&state->map, &state->reader.record, &state->keys,
							   state->workers, workerCount, assignment);
	}

	assignment->worker = barrierWorker < workerCount ? barrierWorker :
						 dispatch_least_loaded(&state->map, state->workers, workerCount);
	assignment->waitCount = 0;
	for (unsigned int worker = 0; worker < workerCount; worker++)
	{
		if (worker != assignment->worker && workerEnd[worker] != 0)
		{
			assignment->waits[assignment->waitCount++] =
				(DispatchWait) {
				worker, workerEnd[worker]
			};
		}
	}
	return true;
}


static bool
dispatch_loop(DispatchState *state, const DispatchRecovery *recovery)
{
	const DispatchRunOptions *options = state->options;
	uint64_t workerEnd[MAX_WAL_WORKERS] = { 0 };
	for (unsigned int worker = 0; worker < options->workerCount; worker++)
	{
		workerEnd[worker] = recovery->workerEnd[worker];
	}
	unsigned int barrierWorker = recovery->barrierWorker;

	while (!dispatch_stopping(state))
	{
		bool available;
		uint64_t durable = shared_load(&options->shared->durableSeq);
		if (!dispatch_next_record(state, durable, &available))
		{
			return false;
		}
		SpoolIndexRecord *txn = &state->reader.record;
		uint64_t cut = shared_load(&options->shared->cut);
		if (!available || shared_load(&options->shared->holdGeneration) != 0 ||
			(cut > 0 && txn->endLSN > cut))
		{
			if (!dispatch_pause(state, available ? DISPATCH_CUT : DISPATCH_EMPTY))
			{
				return false;
			}
			continue;
		}
		dispatch_progress(state);
		if (!dispatch_budget_open(&state->map, state->workers, options->workerCount,
								  options->groupMaxTxns, options->groupMaxRows))
		{
			if (!dispatch_pause(state, DISPATCH_BUDGET))
			{
				return false;
			}
			continue;
		}
		if (!dispatch_keys_read(&state->extractor, &state->reader, &state->context,
								&state->keys))
		{
			return false;
		}

		bool barrier = state->keys.barrier != BARRIER_NONE;
		if (!barrier && barrierWorker < options->workerCount)
		{
			if (!dispatch_drain(state, workerEnd))
			{
				return false;
			}
			dispatch_map_clear(&state->map);
		}
		while (!dispatch_stopping(state) &&
			   (shared_load(&options->shared->holdGeneration) != 0 ||
				((cut = shared_load(&options->shared->cut)) > 0 && txn->endLSN > cut)))
		{
			if (!dispatch_pause(state, DISPATCH_CUT))
			{
				return false;
			}
		}
		if (dispatch_stopping(state))
		{
			break;
		}
		DispatchAssignment assignment;
		if (!dispatch_choose_assignment(state, workerEnd, barrierWorker, &assignment) ||
			!dispatch_map_add(&state->map, txn, assignment.worker, &state->keys))
		{
			log_error("Failed to assign transaction %" PRIu64, txn->seq);
			return false;
		}

		SpoolAssignmentRecord record = {
			.seq = txn->seq, .endLSN = txn->endLSN, .worker = assignment.worker,
			.barrier = barrier, .waitCount = assignment.waitCount
		};
		for (unsigned int i = 0; i < assignment.waitCount; i++)
		{
			record.waits[i] = (SpoolAssignmentWait) {
				.worker = assignment.waits[i].worker, .endLSN = assignment.waits[i].endLSN
			};
		}
		if (!dispatch_append(state, &record))
		{
			return false;
		}
		dispatch_count_writers(state);
		barrierWorker = barrier ? assignment.worker : options->workerCount;
		workerEnd[assignment.worker] = txn->endLSN;
		state->hasRecord = false;

		if ((state->batchCount == DISPATCH_BATCH_MAX || dispatch_starving(state)) &&
			!dispatch_flush(state))
		{
			return false;
		}
	}
	return dispatch_flush(state);
}


static void
dispatch_close(DispatchState *state)
{
	DispatchRelation *relation = NULL;
	DispatchRelation *next = NULL;
	HASH_ITER(hh, state->relations, relation, next)
	{
		HASH_DEL(state->relations, relation);
		free(relation);
	}
	dispatch_free_context(&state->context);
	dispatch_keys_close(&state->extractor);
	dispatch_keys_free(&state->keys);
	dispatch_map_free(&state->map);
	spool_reader_close(&state->reader);
	(void) close(state->log.fd);
}


bool
dispatch_validate_resume(const DispatchRunOptions *options, uint64_t watermark,
						 const FollowWorkerProgress *progress, uint64_t *assignedSeq,
						 bool *originAssigned)
{
	if (options->workerCount < 2 || options->workerCount > MAX_WAL_WORKERS ||
		options->catalog == NULL || options->target == NULL || progress == NULL ||
		assignedSeq == NULL)
	{
		log_error("Invalid dispatcher recovery setup");
		return false;
	}

	uint64_t relationEnd = options->readBeforeSeq == 0 ? UINT64_MAX :
						   options->relationEnd;
	DispatchRecovery recovery = { .barrierWorker = options->workerCount };
	if (!dispatch_validate_facts(options->dirname, options->catalog, options->target,
								 watermark, relationEnd) ||
		!dispatch_recover(options, watermark, false, &recovery))
	{
		return false;
	}
	if (options->readBeforeSeq != 0 && recovery.lastSeq >= options->readBeforeSeq)
	{
		log_error(
			"Refusing to resume: assignment log extends past the recoverable spool");
		return false;
	}
	if (recovery.lastLSN > watermark)
	{
		DispatchState state = {
			.options = options, .watermark = watermark, .log = { .fd = -1 },
			.extractor = { .classify = dispatch_classify, .arg = &state }
		};
		dispatch_keys_init(&state.keys);
		for (unsigned int i = 0; i < options->workerCount; i++)
		{
			state.workers[i].progress = progress[i].progress;
		}
		bool ok = spool_reader_open_before(&state.reader, options->dirname, watermark,
										   options->readBeforeSeq, false, relationEnd) &&
				  dispatch_rebuild(&state, &recovery, recovery.lastSeq, originAssigned);
		dispatch_close(&state);
		if (!ok)
		{
			return false;
		}
	}
	*assignedSeq = recovery.lastSeq;
	return true;
}


bool
dispatch_run(const DispatchRunOptions *options)
{
	if (options->shared == NULL || options->catalog == NULL || options->target == NULL ||
		options->workerCount < 2 || options->workerCount > MAX_WAL_WORKERS ||
		options->groupMaxTxns <= 0 || options->groupMaxRows <= 0 ||
		options->barrierRows == 0 ||
		(options->parent > 0 && getppid() != options->parent) ||
		shared_load(&options->shared->assignedSeq) != 0)
	{
		log_error("Invalid dispatcher setup");
		return false;
	}

	DispatchState state = {
		.options = options,
		.parent = options->parent > 0 ? options->parent : getppid(),
		.watermark = shared_load(&options->shared->lowWaterMark),
		.log = { .fd = -1 },
		.extractor = {
			.rowLimit = options->barrierRows, .classify = dispatch_classify, .arg = &state
		}
	};
	dispatch_keys_init(&state.keys);

	DispatchRecovery recovery = { .barrierWorker = options->workerCount };
	DispatchRecovery synced = { .barrierWorker = options->workerCount };
	dispatch_progress(&state);

	/* Build privately so a refusal cannot trim or publish an assignment. */
	bool ok = spool_reader_open(&state.reader, options->dirname, state.watermark) &&
			  facts_compare(options->catalog, options->target, &state.reader.relations,
							state.watermark) && dispatch_start_facts(&state) &&
			  dispatch_recover(options, state.watermark, false, &recovery) &&
			  dispatch_rebuild(&state, &recovery, shared_load(
								   &options->shared->durableSeq),
							   NULL) &&
			  dispatch_recover(options, state.watermark, true, &synced);
	if (ok && synced.lastSeq != recovery.lastSeq)
	{
		log_error("Assignment log changed during recovery");
		ok = false;
	}
	if (ok)
	{
		state.publishedSeq = recovery.lastSeq;
		shared_store(&options->shared->assignedSeq, recovery.lastSeq);
		cdc_timing_open(&state.timing, -1);
		ok = dispatch_loop(&state, &recovery);
	}

	if (state.timing.file != NULL)
	{
		cdc_timing_close(&state.timing, ok && dispatch_timing_finished(&state));
	}
	dispatch_log_stats(&state);
	dispatch_close(&state);
	return ok;
}
