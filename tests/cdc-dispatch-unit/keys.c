#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ld_keys.h"
#include "ld_stream.h"

#define VALUES(a, b) ((const char *[]) { a, b })

static const char unchanged[] = "";

typedef struct FixtureFacts
{
	RelationClass classes[5];
	uint64_t offsets[5];
} FixtureFacts;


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
message(SpoolWriter *spool, const char *body, size_t length)
{
	char frame[128] = { 'w' };
	check(length <= sizeof(frame) - SPOOL_XLOGDATA_HEADER_SIZE, "test frame fits");
	if (body[0] == 'C')
	{
		frame[8] = body[17];
	}
	memcpy(frame + SPOOL_XLOGDATA_HEADER_SIZE, body, length);
	check(spool_writer_message(spool, frame, SPOOL_XLOGDATA_HEADER_SIZE + length),
		  "write key test frame");
}


static void
relation(SpoolWriter *spool, char oid, char identity, char flags, char column)
{
	char body[] = {
		'R', 0, 0, 0, oid, 0, 'r', 0, identity, 0, 2,
		flags & 1, column, 0, 0, 0, 0, 25, -1, -1, -1, -1,
		(flags >> 1) & 1, 'v', 0, 0, 0, 0, 25, -1, -1, -1, -1
	};
	message(spool, body, sizeof(body));
}


static char *
tuple(char *buf, char tag, const char *cols[2])
{
	*buf++ = tag;
	*buf++ = 0;
	*buf++ = 2;
	for (int i = 0; i < 2; i++)
	{
		if (cols[i] == unchanged)
		{
			*buf++ = 'u';
		}
		else if (cols[i] == NULL)
		{
			*buf++ = 'n';
		}
		else
		{
			size_t len = strlen(cols[i]);
			check(len <= 16, "test key fits");
			*buf++ = 't';
			*buf++ = 0;
			*buf++ = 0;
			*buf++ = 0;
			*buf++ = (char) len;
			memcpy(buf, cols[i], len);
			buf += len;
		}
	}
	return buf;
}


static void
change(SpoolWriter *spool, char action, char oid, char oldTag,
	   const char *old[2], const char *new[2])
{
	char body[96] = { action, 0, 0, 0, oid };
	char *end = body + 5;

	if (old != NULL)
	{
		end = tuple(end, oldTag, old);
	}
	if (new != NULL)
	{
		end = tuple(end, 'N', new);
	}
	message(spool, body, end - body);
}


static void
begin(SpoolWriter *spool, char lsn)
{
	char body[21] = { 'B', [8] = lsn, [20] = lsn };
	message(spool, body, sizeof(body));
}


static void
commit(SpoolWriter *spool, char lsn)
{
	char body[26] = { 'C', [9] = lsn, [17] = lsn + 1 };
	message(spool, body, sizeof(body));
}


static bool
classify(void *arg, PgoutputRelationCache *relation, RelationClass *class)
{
	FixtureFacts *facts = arg;
	check(relation->relOid >= 1 && relation->relOid <= 5, "known fixture relation");
	*class = facts->classes[relation->relOid - 1];
	facts->offsets[relation->relOid - 1] = relation->spoolRecordOffset;
	return true;
}


static bool
read_keys(DispatchKeyExtractor *extractor, SpoolReader *reader,
		  StreamContext *stream, DispatchKeys *keys)
{
	bool found = false;
	check(spool_reader_next(reader, &found) && found, "read key test transaction");
	return dispatch_keys_read(extractor, reader, stream, keys);
}


static bool
table_key(const DispatchKeys *keys, uint32_t oid, bool writer)
{
	const DispatchTableKey *table = (const DispatchTableKey *) keys->tables.data;
	return keys->tables.len == sizeof(*table) &&
		   table->oid == oid && table->writer == writer;
}


int
main(void)
{
	char dirname[] = "/tmp/dispatch-keys-XXXXXX";
	SpoolHeader header = { .firstSeq = 1, .systemId = 7, .timeline = 1 };
	SpoolWriter spool = { 0 };
	check(mkdtemp(dirname) != NULL &&
		  spool_writer_create(&spool, dirname, &header, 1024 * 1024),
		  "open key test spool");

	begin(&spool, 10);
	relation(&spool, 1, 'd', 1, 'k');
	char type[] = { 'Y', 0, 0, 0, 1, 0, 't', 0 };
	message(&spool, type, sizeof(type));
	relation(&spool, 2, 'f', 3, 'k');
	relation(&spool, 3, 'n', 0, 'k');
	relation(&spool, 4, 'd', 1, 'k');
	relation(&spool, 5, 'd', 1, 'k');
	change(&spool, 'I', 1, 0, NULL, VALUES("1", "ignored"));
	change(&spool, 'I', 1, 0, NULL, VALUES("2", "ignored"));
	commit(&spool, 10);

	begin(&spool, 12);
	change(&spool, 'U', 1, 'K', VALUES("1", NULL), VALUES("2", "other"));
	commit(&spool, 12);

	begin(&spool, 14);
	change(&spool, 'U', 1, 0, NULL, VALUES("1", "other"));
	change(&spool, 'D', 1, 'K', VALUES("2", NULL), NULL);
	commit(&spool, 14);

	begin(&spool, 16);
	change(&spool, 'I', 3, 0, NULL, VALUES("1", "no identity"));
	commit(&spool, 16);

	begin(&spool, 18);
	change(&spool, 'I', 2, 0, NULL, VALUES("long", ""));
	change(&spool, 'I', 2, 0, NULL, VALUES("long", NULL));
	commit(&spool, 18);

	begin(&spool, 20);
	change(&spool, 'U', 2, 'O', VALUES("long", ""), VALUES(unchanged, NULL));
	commit(&spool, 20);

	begin(&spool, 22);
	change(&spool, 'D', 2, 'O', VALUES("long", NULL), NULL);
	commit(&spool, 22);

	for (char lsn = 24; lsn <= 28; lsn += 2)
	{
		begin(&spool, lsn);
		if (lsn == 24)
		{
			change(&spool, 'I', 4, 0, NULL, VALUES("1", "a"));
		}
		else if (lsn == 26)
		{
			change(&spool, 'U', 4, 0, NULL, VALUES("1", "b"));
		}
		else
		{
			change(&spool, 'D', 4, 'K', VALUES("1", NULL), NULL);
		}
		commit(&spool, lsn);
	}

	begin(&spool, 30);
	change(&spool, 'I', 5, 0, NULL, VALUES("1", "a"));
	commit(&spool, 30);

	begin(&spool, 32);
	relation(&spool, 2, 'f', 3, 'q');
	char truncate[] = { 'T', 0, 0, 0, 2, 2, 0, 0, 0, 1, 0, 0, 0, 2 };
	message(&spool, truncate, sizeof(truncate));
	commit(&spool, 32);

	begin(&spool, 34);
	relation(&spool, 1, 'd', 1, 'k');
	change(&spool, 'I', 1, 0, NULL, VALUES("1", "same"));
	commit(&spool, 34);

	begin(&spool, 36);
	change(&spool, 'I', 1, 0, NULL, VALUES("1", "old"));
	relation(&spool, 1, 'd', 2, 'k');
	change(&spool, 'I', 1, 0, NULL, VALUES("1", "new"));
	commit(&spool, 36);

	begin(&spool, 38);
	change(&spool, 'I', 1, 0, NULL, VALUES("1", "a"));
	change(&spool, 'I', 1, 0, NULL, VALUES("2", "b"));
	change(&spool, 'I', 1, 0, NULL, VALUES("3", "c"));
	commit(&spool, 38);

	begin(&spool, 40);
	change(&spool, 'I', 2, 0, NULL, VALUES("a", "b"));
	change(&spool, 'U', 2, 'O', VALUES("a", "b"), VALUES("a", "c"));
	commit(&spool, 40);

	begin(&spool, 42);
	change(&spool, 'U', 1, 0, NULL, VALUES("1", unchanged));
	commit(&spool, 42);

	begin(&spool, 44);
	char shortTuple[] = { 'I', 0, 0, 0, 1, 'N', 0, 2, 'n', 't', 0, 0, 0, 1 };
	message(&spool, shortTuple, sizeof(shortTuple));
	commit(&spool, 44);

	begin(&spool, 46);
	char emptyTruncate[] = { 'T', 0, 0, 0, 0, 0 };
	message(&spool, emptyTruncate, sizeof(emptyTruncate));
	commit(&spool, 46);

	check(spool_writer_flush(&spool), "sync key test transactions");
	spool_writer_close(&spool);

	unsetenv("PGCOPYDB_APPLY_BARRIER_ROWS");
	check(dispatch_keys_row_limit() == 100000, "default barrier limit");
	setenv("PGCOPYDB_APPLY_BARRIER_ROWS", "2", 1);
	FixtureFacts facts = {
		.classes = { FACT_KEYED, FACT_KEYLESS, FACT_KEYED, FACT_SERIAL, FACT_BARRIER }
	};
	DispatchKeyExtractor extractor = {
		.rowLimit = dispatch_keys_row_limit(), .classify = classify, .arg = &facts
	};
	SpoolReader reader = { 0 };
	StreamContext stream = { 0 };
	DispatchKeys keys = { 0 };
	dispatch_keys_init(&keys);
	check(spool_reader_open(&reader, dirname, 0), "read key test spool");

	check(read_keys(&extractor, &reader, &stream, &keys), "read two inserts");
	check(keys.rows.len == 2 * sizeof(uint64_t), "INSERT uses each new tuple");
	uint64_t inserted[2];
	memcpy(inserted, keys.rows.data, sizeof(inserted));
	check(inserted[0] != inserted[1] && keys.tables.len == 0 &&
		  keys.changes == 2 && keys.barrier == BARRIER_NONE,
		  "two changes at the limit have distinct row keys and no table key");

	check(read_keys(&extractor, &reader, &stream, &keys), "read key-changing update");
	check(keys.rows.len == sizeof(inserted) &&
		  memcmp(keys.rows.data, inserted, sizeof(inserted)) == 0,
		  "UPDATE takes the old key and the new key");

	check(read_keys(&extractor, &reader, &stream, &keys), "read update and delete");
	check(keys.rows.len == sizeof(inserted) &&
		  memcmp(keys.rows.data, inserted, sizeof(inserted)) == 0,
		  "unchanged UPDATE takes its new tuple and DELETE takes its old tuple");

	check(read_keys(&extractor, &reader, &stream, &keys) && keys.rows.len == 0,
		  "relation without identity flags has no row key");

	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 2, false),
		  "keyless INSERT reads the table key");
	uint64_t full[2];
	check(keys.rows.len == sizeof(full), "FULL uses the whole tuple");
	memcpy(full, keys.rows.data, sizeof(full));
	check(full[0] != full[1],
		  "row key distinguishes NULL from empty text");

	check(read_keys(&extractor, &reader, &stream, &keys) &&
		  keys.rows.len == sizeof(full) && memcmp(keys.rows.data, full, sizeof(full)) ==
		  0 &&
		  keys.barrier == BARRIER_NONE, "new TOAST key uses the old tuple value");
	check(table_key(&keys, 2, true), "keyless UPDATE writes the table key");
	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 2, true),
		  "keyless DELETE writes the table key");

	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 4, true),
		  "serial INSERT writes the table key");
	check(keys.rows.len == sizeof(uint64_t) &&
		  memcmp(keys.rows.data, &inserted[0], sizeof(uint64_t)) != 0,
		  "same-sized identity tuples with equal values differ by relation");
	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 4, true),
		  "serial UPDATE writes the table key");
	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 4, true),
		  "serial DELETE writes the table key");

	check(read_keys(&extractor, &reader, &stream, &keys) && keys.barrier ==
		  BARRIER_RELATION,
		  "barrier relation makes a barrier");
	uint64_t previousOffset = facts.offsets[1];
	check(read_keys(&extractor, &reader, &stream, &keys) && keys.barrier ==
		  BARRIER_TRUNCATE &&
		  keys.changes == 1, "multi-table TRUNCATE is one barrier change");
	PgoutputRelationCache *changed = NULL;
	uint32_t oid = 2;
	HASH_FIND_INT(stream.pgoutputRelationCache, &oid, changed);
	check(changed != NULL && facts.offsets[1] > previousOffset &&
		  facts.offsets[1] == changed->spoolRecordOffset,
		  "TRUNCATE classifies the changed relation at its new spool offset");
	check(read_keys(&extractor, &reader, &stream, &keys) && keys.barrier == BARRIER_NONE,
		  "repeated relation definition is not a barrier");
	check(read_keys(&extractor, &reader, &stream, &keys) &&
		  keys.barrier == BARRIER_DEFINITION &&
		  keys.rows.len == sizeof(inserted) &&
		  memcmp(keys.rows.data, keys.rows.data + sizeof(uint64_t), sizeof(uint64_t)) !=
		  0,
		  "changed definition inside a transaction affects the later row key");
	check(read_keys(&extractor, &reader, &stream, &keys) && keys.barrier ==
		  BARRIER_ROW_LIMIT &&
		  keys.changes == 3 && keys.rows.len == 0, "row limit bounds retained keys");
	check(read_keys(&extractor, &reader, &stream, &keys) && table_key(&keys, 2, true),
		  "keyless INSERT followed by UPDATE promotes the table key to writer");
	check(!read_keys(&extractor, &reader, &stream, &keys),
		  "missing key value is an error");
	check(!read_keys(&extractor, &reader, &stream, &keys),
		  "short key payload is an error");
	check(!read_keys(&extractor, &reader, &stream, &keys),
		  "empty TRUNCATE is an error");
	bool found = false;
	check(spool_reader_next(&reader, &found) && !found, "consumed all transactions");

	spool_reader_close(&reader);
	dispatch_keys_close(&extractor);
	dispatch_keys_free(&keys);
	puts("PASS: keys");
	return 0;
}
