#include "postgres.h"
#include "postgres_fe.h"

#include "env_utils.h"
#include "ld_keys.h"
#include "ld_stream.h"
#include "log.h"
#include "lookup3.h"
#include "string_utils.h"

typedef struct DispatchKeyRelation
{
	uint32_t oid;
	RelationClass class;
	uint64_t recordOffset;
	uint64_t tableTxn;
	size_t tableOffset;
	bool classified;
	bool uncertain;
	UT_hash_handle hh;
} DispatchKeyRelation;

typedef struct DispatchKeyField
{
	const char *wire;
	int length;
} DispatchKeyField;


int
dispatch_keys_row_limit(void)
{
	const char *name = "PGCOPYDB_APPLY_BARRIER_ROWS";
	const int fallback = 100000;
	char value[BUFSIZE];
	int limit = 0;

	if (!env_exists(name))
	{
		return fallback;
	}

	if (get_env_copy(name, value, sizeof(value)) &&
		stringToInt(value, &limit) && limit > 0)
	{
		return limit;
	}

	log_warn("Ignoring %s, expected a positive integer, using %d", name, fallback);
	return fallback;
}


void
dispatch_keys_init(DispatchKeys *keys)
{
	initPQExpBuffer(&keys->rows);
	initPQExpBuffer(&keys->tables);
}


void
dispatch_keys_free(DispatchKeys *keys)
{
	termPQExpBuffer(&keys->rows);
	termPQExpBuffer(&keys->tables);
}


void
dispatch_keys_close(DispatchKeyExtractor *extractor)
{
	DispatchKeyRelation *rel = NULL;
	DispatchKeyRelation *next = NULL;

	HASH_ITER(hh, extractor->relations, rel, next)
	{
		HASH_DEL(extractor->relations, rel);
		free(rel);
	}
	free(extractor->oldFields);
	extractor->oldFields = NULL;
	extractor->oldCapacity = 0;
}


static DispatchKeyRelation *
keys_add_relation(DispatchKeyExtractor *extractor, uint32_t oid, uint64_t offset)
{
	DispatchKeyRelation *state = (DispatchKeyRelation *) calloc(1, sizeof(*state));
	if (state == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return NULL;
	}
	state->oid = oid;
	state->recordOffset = offset;
	HASH_ADD_INT(extractor->relations, oid, state);
	return state;
}


/* Seed definitions at W without classifying or storing facts for them. */
bool
dispatch_keys_seed(DispatchKeyExtractor *extractor, uint32_t oid, uint64_t offset,
				   bool uncertain)
{
	DispatchKeyRelation *state = NULL;
	HASH_FIND_INT(extractor->relations, &oid, state);
	if (state == NULL)
	{
		state = keys_add_relation(extractor, oid, offset);
		if (state == NULL)
		{
			return false;
		}
	}
	state->recordOffset = offset;
	state->uncertain = uncertain;
	return true;
}


/* Resolve class again only when the wire definition used by DML changes. */
static bool
keys_relation(DispatchKeyExtractor *extractor, const SpoolRelationCursor *log,
			  PgoutputRelationCache *rel, DispatchKeyRelation **state, bool *changed)
{
	HASH_FIND_INT(extractor->relations, &rel->relOid, *state);
	*changed = false;

	if (*state != NULL && (*state)->classified &&
		(*state)->recordOffset == rel->spoolRecordOffset)
	{
		return true;
	}

	if (*state != NULL && !(*state)->uncertain &&
		(*state)->recordOffset != rel->spoolRecordOffset)
	{
		uint64_t before = (*state)->recordOffset;
		uint64_t after = rel->spoolRecordOffset;
		SpoolRelationRecord oldRecord, newRecord;

		if (before >= log->size || after >= log->size ||
			spool_relation_decode(log->bytes + before, log->size - before, &oldRecord) !=
			SPOOL_FRAME_OK ||
			spool_relation_decode(log->bytes + after, log->size - after, &newRecord) !=
			SPOOL_FRAME_OK)
		{
			log_error("Cannot resolve the pgoutput definition for relation %u",
					  rel->relOid);
			return false;
		}

		*changed = oldRecord.length != newRecord.length ||
				   memcmp(oldRecord.message, newRecord.message, oldRecord.length) != 0;
	}

	RelationClass class;

	if (!extractor->classify(extractor->arg, rel, &class))
	{
		return false;
	}

	if (*state == NULL)
	{
		*state = keys_add_relation(extractor, rel->relOid, rel->spoolRecordOffset);
		if (*state == NULL)
		{
			return false;
		}
	}

	(*state)->class = class;
	(*state)->recordOffset = rel->spoolRecordOffset;
	(*state)->classified = true;
	*changed = *changed || (*state)->uncertain;
	(*state)->uncertain = false;
	return true;
}


/* A transaction uses one table key per relation, with writes taking precedence. */
static void
keys_table(DispatchKeyExtractor *extractor, DispatchKeys *keys,
		   DispatchKeyRelation *state, char action)
{
	if (state->class != FACT_KEYLESS && state->class != FACT_SERIAL)
	{
		return;
	}

	bool writer = state->class == FACT_SERIAL || action != 'I';

	if (state->tableTxn != extractor->transaction)
	{
		DispatchTableKey table = { .oid = state->oid, .writer = writer };
		state->tableTxn = extractor->transaction;
		state->tableOffset = keys->tables.len;
		appendBinaryPQExpBuffer(&keys->tables, (const char *) &table, sizeof(table));
	}
	else if (writer)
	{
		DispatchTableKey *table =
			(DispatchTableKey *) (keys->tables.data + state->tableOffset);
		table->writer = true;
	}
}


/* Hash each field's wire status, length and bytes without copying its value. */
static bool
keys_tuple(const char *buf, int len, int *pos, const PgoutputRelationCache *rel,
		   DispatchKeyField *save, const DispatchKeyField *old, bool retain, PQExpBuffer
		   rows)
{
	if (len - *pos < 2 || pgout_i16(buf, pos, len) != rel->natts)
	{
		return false;
	}

	uint32_t low = 0;
	uint32_t high = 0;
	bool hasKey = false;

	if (retain)
	{
		hashlittle2(buf + 1, sizeof(rel->relOid), &low, &high);
	}

	for (int col = 0; col < rel->natts; col++)
	{
		int start = *pos;
		char status = (char) pgout_u8(buf, pos, len);

		if (status == 't')
		{
			if (len - *pos < 4)
			{
				return false;
			}

			uint32_t length = pgout_u32(buf, pos, len);
			if (length > (uint32_t) (len - *pos))
			{
				return false;
			}

			*pos += (int) length;
		}
		else if (status != 'n' && status != 'u')
		{
			return false;
		}

		DispatchKeyField field = { .wire = buf + start, .length = *pos - start };
		PgoutputAttrCache *attr = NULL;

		if (save != NULL)
		{
			save[col] = field;
		}

		HASH_FIND_INT(rel->attrs, &col, attr);
		if (attr == NULL)
		{
			return false;
		}
		if (!attr->isReplicaIdentity && rel->replicaIdentity != 'f')
		{
			continue;
		}

		if (status == 'u')
		{
			if (old == NULL || old[col].wire[0] == 'u')
			{
				log_error("Missing pgoutput key value for %s.%s column %s",
						  rel->nspname, rel->relname, attr->attname);
				return false;
			}
			field = old[col];
		}

		if (retain)
		{
			hashlittle2(field.wire, field.length, &low, &high);
		}
		hasKey = true;
	}

	if (retain && hasKey)
	{
		uint64_t row = ((uint64_t) high << 32) | low;
		appendBinaryPQExpBuffer(rows, (const char *) &row, sizeof(row));
	}

	return true;
}


static bool
keys_change(DispatchKeyExtractor *extractor, SpoolReader *reader,
			StreamContext *context, DispatchKeys *keys, const char *buf, int len)
{
	char action = buf[0];
	int pos = 1;

	if (action == 'T')
	{
		if (len < 10 || (len - 6) % 4 != 0 ||
			pgout_u32(buf, &pos, len) != (uint32_t) (len - 6) / 4)
		{
			return false;
		}

		/* TRUNCATE can be the first use of a changed relation definition. */
		pos++;
		while (pos < len)
		{
			uint32_t oid = pgout_u32(buf, &pos, len);
			PgoutputRelationCache *rel = NULL;
			HASH_FIND_INT(context->pgoutputRelationCache, &oid, rel);
			DispatchKeyRelation *state = NULL;
			bool changed = false;
			if (rel == NULL ||
				!keys_relation(extractor, &reader->relations, rel, &state, &changed))
			{
				return false;
			}
		}

		if (keys->barrier == BARRIER_NONE)
		{
			keys->barrier = BARRIER_TRUNCATE;
		}
		return true;
	}

	if (len < 6)
	{
		return false;
	}

	uint32_t oid = pgout_u32(buf, &pos, len);
	PgoutputRelationCache *rel = NULL;

	HASH_FIND_INT(context->pgoutputRelationCache, &oid, rel);
	if (rel == NULL || rel->natts < 0 || rel->natts > INT16_MAX)
	{
		return false;
	}

	DispatchKeyRelation *state = NULL;
	bool changed = false;

	if (!keys_relation(extractor, &reader->relations, rel, &state, &changed))
	{
		return false;
	}
	if (keys->barrier == BARRIER_NONE)
	{
		if (changed)
		{
			keys->barrier = BARRIER_DEFINITION;
		}
		else if (state->class == FACT_BARRIER)
		{
			keys->barrier = BARRIER_RELATION;
		}
	}

	keys_table(extractor, keys, state, action);

	bool retain = reader->record.changes <= extractor->rowLimit;
	char tag = (char) pgout_u8(buf, &pos, len);
	bool hasOld = tag == 'K' || tag == 'O';
	DispatchKeyField *old = NULL;

	if (hasOld && action != 'I')
	{
		if (action == 'U')
		{
			if (rel->natts > extractor->oldCapacity)
			{
				DispatchKeyField *fields = realloc(extractor->oldFields,
												   rel->natts * sizeof(DispatchKeyField));
				if (fields == NULL)
				{
					log_error(ALLOCATION_FAILED_ERROR);
					return false;
				}

				extractor->oldFields = fields;
				extractor->oldCapacity = rel->natts;
			}
			old = extractor->oldFields;
		}

		if (!keys_tuple(buf, len, &pos, rel, old, NULL, retain, &keys->rows))
		{
			return false;
		}

		if (action == 'D')
		{
			return pos == len;
		}

		tag = (char) pgout_u8(buf, &pos, len);
	}

	return action != 'D' && tag == 'N' &&
		   keys_tuple(buf, len, &pos, rel, NULL, old, retain,
					  &keys->rows) &&
		   pos == len;
}


/* Read all changes, even in a barrier, to validate keys and track definitions. */
bool
dispatch_keys_read(DispatchKeyExtractor *extractor, SpoolReader *reader,
				   StreamContext *context, DispatchKeys *keys)
{
	resetPQExpBuffer(&keys->rows);
	resetPQExpBuffer(&keys->tables);
	keys->changes = 0;
	keys->barrier = BARRIER_NONE;
	extractor->transaction++;

	bool done = false;
	const char *message = NULL;
	uint32_t length = 0;

	while (!done)
	{
		if (!spool_reader_frame(reader, context, &message, &length, &done))
		{
			return false;
		}
		if (done)
		{
			break;
		}

		const char *body = message + SPOOL_XLOGDATA_HEADER_SIZE;

		switch (body[0])
		{
			case 'B':
			case 'C':
			case 'O':
			case 'R':
			case 'Y':
			{
				continue;
			}

			case 'I':
			case 'U':
			case 'D':
			case 'T':
			{
				if (keys_change(extractor, reader, context, keys, body,
								length - SPOOL_XLOGDATA_HEADER_SIZE))
				{
					keys->changes++;
					break;
				}
			}

			/* fall through */
			default:
			{
				log_error("Invalid pgoutput change in spool transaction " UINT64_FORMAT
						  ", after " UINT64_FORMAT " changes",
						  reader->record.seq, keys->changes);
				return false;
			}
		}

		if (PQExpBufferBroken(&keys->rows) || PQExpBufferBroken(&keys->tables))
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}
	}

	if (keys->changes != reader->record.changes)
	{
		log_error(
			"Spool transaction " UINT64_FORMAT " change count does not match its index",
			reader->record.seq);
		return false;
	}
	if (keys->barrier == BARRIER_NONE && keys->changes > extractor->rowLimit)
	{
		keys->barrier = BARRIER_ROW_LIMIT;
	}

	return true;
}
