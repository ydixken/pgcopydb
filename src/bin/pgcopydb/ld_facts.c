#include "ld_stream.h"
#include "ld_facts.h"
#include "parsing_utils.h"
#include "sql_queries.h"

static char *classNames[] = { "keyed", "keyless", "serial", "barrier" };


RelationClass
facts_class(const TargetApplyFacts *facts, bool fullIdentity)
{
	if (!facts->relkind || facts->relkind == 'm' || facts->replicaTrigger ||
		facts->replicaRule)
	{
		return FACT_BARRIER;
	}
	if (facts->uncovered)
	{
		return FACT_SERIAL;
	}
	if (fullIdentity && !facts->immediateKey)
	{
		return FACT_KEYLESS;
	}
	return FACT_KEYED;
}


void
facts_log(const PgoutputRelationCache *relation, const TargetApplyFacts *facts)
{
	RelationClass class = facts_class(facts, relation->replicaIdentity == 'f');
	log_info("Target relation \"%s\".\"%s\" is %s",
			 relation->nspname, relation->relname, classNames[class]);
	if (class == FACT_BARRIER)
	{
		const char *reason = !facts->relkind ? "missing on the target" :
							 facts->relkind == 'm' ? "materialized view" :
							 facts->replicaTrigger ? "replica-enabled trigger" :
							 "replica-enabled rule";
		log_notice("Barrier table \"%s\".\"%s\": %s",
				   relation->nspname, relation->relname, reason);
	}
}


bool
facts_check_version(PGSQL *target)
{
	if (!pgsql_server_version(target))
	{
		return false;
	}
	if (target->pgversion_num < 120000)
	{
		log_error("Option --follow-mode performance with multiple WAL workers "
				  "requires PostgreSQL 12 or later on the target, found %s",
				  target->pgversion);
		return false;
	}
	return true;
}


typedef struct FactsReadContext
{
	char sqlstate[SQLSTATE_LENGTH];
	PgoutputRelationCache *relation;
	TargetApplyFacts *facts;
	bool parsed;
} FactsReadContext;


/* A narrower target modifier can turn two different source keys into one. */
static bool
matching_key_column(PgoutputRelationCache *relation, const char *name,
					uint32_t targetType, int targetMod)
{
	PgoutputAttrCache *attr = NULL, *next = NULL;
	HASH_ITER(hh, relation->attrs, attr, next)
	{
		if (!attr->isReplicaIdentity || !streq(attr->attname, name))
		{
			continue;
		}

		bool stringTypes = (attr->typeOID == TEXTOID || attr->typeOID == 1043) &&
						   (targetType == TEXTOID || targetType == 1043);
		bool typesMatch = attr->typeOID == targetType || stringTypes;
		return typesMatch &&
			   (targetMod < 0 || (attr->typmod >= 0 && attr->typmod <= targetMod) ||
				((targetType == 1114 || targetType == 1184) && targetMod == 6));
	}
	return false;
}


static bool
fact_bool(PGresult *result, int row, int column)
{
	return *PQgetvalue(result, row, column) == 't';
}


static bool
matches_column(PgoutputRelationCache *rel, PGresult *result, int row, bool *matches)
{
	uint32_t type = 0;
	int mod = 0;
	*matches = false;
	if (PQgetisnull(result, row, 9) || !fact_bool(result, row, 13))
	{
		return true;
	}
	if (!stringToUInt32(PQgetvalue(result, row, 10), &type) ||
		!stringToInt(PQgetvalue(result, row, 11), &mod))
	{
		log_error("Invalid type in the target apply facts query");
		return false;
	}
	*matches = matching_key_column(rel, PQgetvalue(result, row, 9), type, mod);
	return true;
}


static void
parse_facts(void *ctx, PGresult *result)
{
	FactsReadContext *context = ctx;
	PgoutputRelationCache *rel = context->relation;
	TargetApplyFacts *facts = context->facts;
	int rows = PQntuples(result);
	if (rows < 1 || PQnfields(result) != 15)
	{
		log_error("Unexpected result from the target apply facts query");
		return;
	}

	facts->relkind = *PQgetvalue(result, 0, 0);
	facts->replicaTrigger = fact_bool(result, 0, 1);
	facts->replicaRule = fact_bool(result, 0, 2);

	int flagged = 0;
	PgoutputAttrCache *attr = NULL, *next = NULL;
	HASH_ITER(hh, rel->attrs, attr, next)
	{
		flagged += attr->isReplicaIdentity;
	}

	int row = 0;
	while (row < rows && !PQgetisnull(result, row, 3))
	{
		const char *indexOid = PQgetvalue(result, row, 3);
		int nkeys = 0;
		if (!stringToInt(PQgetvalue(result, row, 8), &nkeys) ||
			nkeys <= 0 || nkeys > rows - row)
		{
			log_error("Invalid key count for target index %s", indexOid);
			return;
		}

		bool exclusion = fact_bool(result, row, 4);
		bool valid = fact_bool(result, row, 5);
		bool immediate = fact_bool(result, row, 6) && (valid || fact_bool(result, row,
																		  14));
		bool plain = !fact_bool(result, row, 7);
		bool allNotNull = true;
		bool covered = valid && nkeys == flagged && rel->replicaIdentity != 'f';
		for (int k = 0; k < nkeys; k++, row++)
		{
			if (!streq(indexOid, PQgetvalue(result, row, 3)))
			{
				log_error("Incomplete key list for target index %s", indexOid);
				return;
			}
			bool expression = PQgetisnull(result, row, 9);
			plain &= !expression;
			allNotNull &= fact_bool(result, row, 12);
			if (covered && !matches_column(rel, result, row, &covered))
			{
				return;
			}
		}
		facts->uncovered |= exclusion || (immediate && !(plain && covered));
		facts->immediateKey |= !exclusion && valid && immediate && plain && allNotNull;
	}
	if (rel->replicaIdentity != 'f')
	{
		int matches = 0;
		for (; row < rows; row++)
		{
			bool match = false;
			if (!matches_column(rel, result, row, &match))
			{
				return;
			}
			matches += match;
		}
		facts->uncovered |= matches != flagged;
	}
	context->parsed = true;
}


bool
facts_read(PGSQL *target, PgoutputRelationCache *relation, TargetApplyFacts *facts)
{
	const char *sql = NULL;
	const char *params[] = { relation->nspname, relation->relname };
	Oid types[] = { TEXTOID, TEXTOID };
	FactsReadContext context = { .relation = relation, .facts = facts };
	*facts = (TargetApplyFacts) {
		0
	};

	return facts_check_version(target) && pgcopydb_sql_list_target_apply_facts(&sql) &&
		   pgsql_execute_with_params(target, sql, 2, types, params,
									 &context, &parse_facts) && context.parsed;
}


static bool
facts_prune(DatabaseCatalog *catalog, uint32_t oid)
{
	SQLiteQuery query = { 0 };
	if (!catalog_sql_prepare(catalog->db, "select replay_lsn from sentinel where id = 1",
							 &query))
	{
		return false;
	}
	uint64_t watermark = 0;
	int rc = catalog_sql_step(&query);
	const char *lsn = rc == SQLITE_ROW ? (const char *) sqlite3_column_text(query.ppStmt,
																			0)
					  : NULL;
	bool ok = (rc == SQLITE_ROW || rc == SQLITE_DONE) &&
			  (lsn == NULL || parseLSN(lsn, &watermark));
	if (!catalog_sql_finalize(&query) || !ok)
	{
		log_error("Failed to read the saved watermark for target facts");
		return false;
	}
	if (watermark == 0)
	{
		return true;
	}

	char saved[17];
	sformat(saved, sizeof(saved), "%016" PRIX64, watermark);
	const char *sql =
		"delete from cdc_target_fact_revision where oid = ?1 and record_offset < "
		"(select max(record_offset) from cdc_target_fact_revision "
		"where oid = ?1 and first_end <= ?2)";
	BindParam params[] = {
		{ BIND_PARAMETER_TYPE_INT64, "oid", oid, NULL },
		{ BIND_PARAMETER_TYPE_TEXT, "first_end", 0, saved }
	};
	return catalog_sql_prepare(catalog->db, sql, &query) &&
		   catalog_sql_bind(&query, params, 2) && catalog_sql_execute_once(&query);
}


bool
facts_store(DatabaseCatalog *catalog, uint32_t oid, uint64_t recordOffset,
			RelationClass class, uint64_t firstEnd)
{
	if (recordOffset > INT64_MAX || class < FACT_KEYED || class > FACT_BARRIER ||
		firstEnd == 0)
	{
		log_error("Invalid target facts for relation %u", oid);
		return false;
	}

	/* Fixed-width hex keeps the full uint64 LSN sortable in SQLite. */
	char lsn[17];
	sformat(lsn, sizeof(lsn), "%016" PRIX64, firstEnd);
	const char *sql =
		"insert into cdc_target_fact_revision(oid, fact, class, record_offset, first_end) "
		"values(?,?,?,?,?) on conflict(oid, record_offset) do nothing";
	BindParam params[] = {
		{ BIND_PARAMETER_TYPE_INT64, "oid", oid, NULL },
		{ BIND_PARAMETER_TYPE_TEXT, "fact", 0, classNames[class] },
		{ BIND_PARAMETER_TYPE_INT, "class", class, NULL },
		{ BIND_PARAMETER_TYPE_INT64, "record_offset", recordOffset, NULL },
		{ BIND_PARAMETER_TYPE_TEXT, "first_end", 0, lsn }
	};
	SQLiteQuery query = { 0 };
	if (!semaphore_lock(&catalog->sema))
	{
		return false;
	}
	bool ok = catalog_sql_prepare(catalog->db, sql, &query) &&
			  catalog_sql_bind(&query, params, 5) && catalog_sql_execute_once(&query) &&
			  (sqlite3_changes(catalog->db) == 0 || facts_prune(catalog, oid));
	return semaphore_unlock(&catalog->sema) && ok;
}


static bool
facts_relation_record(const SpoolRelationCursor *relations, uint32_t oid,
					  uint64_t offset, SpoolRelationRecord *record)
{
	int pos = 1;
	if (offset >= relations->size ||
		spool_relation_decode(relations->bytes + offset, relations->size - offset,
							  record) != SPOOL_FRAME_OK ||
		record->message[0] != 'R' || pgout_u32(record->message, &pos, record->length) !=
		oid)
	{
		log_error("Invalid stored RELATION record for relation %u at offset %llu",
				  oid, (unsigned long long) offset);
		return false;
	}
	return true;
}


static bool
compare_record(PGSQL *target, const SpoolRelationCursor *relations, sqlite3_stmt *stmt)
{
	uint32_t oid = sqlite3_column_int64(stmt, 0);
	const char *stored = (const char *) sqlite3_column_text(stmt, 1);
	int class = sqlite3_column_int(stmt, 2);
	uint64_t offset = sqlite3_column_int64(stmt, 3);
	SpoolRelationRecord record = { 0 };
	if (!facts_relation_record(relations, oid, offset, &record))
	{
		return false;
	}

	StreamContext context = { 0 };
	if (!pgoutput_replace_relation(&context, record.message, record.length))
	{
		return false;
	}
	PgoutputRelationCache *rel = context.pgoutputRelationCache;
	TargetApplyFacts facts = { 0 };
	bool ok = facts_read(target, rel, &facts);
	if (ok)
	{
		RelationClass now = facts_class(&facts, rel->replicaIdentity == 'f');
		if (class != (int) now || stored == NULL || !streq(stored, classNames[now]))
		{
			log_error("Refusing to resume: target facts changed for \"%s\".\"%s\" "
					  "(stored %s, now %s). Undo the change on the target or start over.",
					  rel->nspname, rel->relname, stored ? stored : "(null)",
					  classNames[now]);
			ok = false;
		}
	}
	pgoutput_forget_relation(&context, oid);
	return ok;
}


/* A read-only start must also work before the catalog has been upgraded. */
static bool
facts_tables(DatabaseCatalog *catalog, bool *legacy, bool *revisions)
{
	SQLiteQuery query = { 0 };
	const char *sql = "select name from sqlite_master where type = 'table' and "
					  "name in ('cdc_target_facts', 'cdc_target_fact_revision')";
	if (!catalog_sql_prepare(catalog->db, sql, &query))
	{
		return false;
	}
	int rc;
	while ((rc = catalog_sql_step(&query)) == SQLITE_ROW)
	{
		const char *name = (const char *) sqlite3_column_text(query.ppStmt, 0);
		*legacy |= streq(name, "cdc_target_facts");
		*revisions |= streq(name, "cdc_target_fact_revision");
	}
	return catalog_sql_finalize(&query) && rc == SQLITE_DONE;
}


#define FACT_REVISION_READ \
	"select oid, fact, class, record_offset, first_end from cdc_target_fact_revision r " \
	"where not exists(select 1 from cdc_target_fact_revision n where n.oid = r.oid " \
	"and n.record_offset > r.record_offset and n.first_end <= ?1)"
#define FACT_LEGACY_READ \
	"select oid, fact, class, record_offset, null as first_end from cdc_target_facts r " \
	"where ?1 is not null"
#define FACT_LEGACY_ACTIVE \
	" and not exists(select 1 from cdc_target_fact_revision n where n.oid = r.oid " \
	"and n.record_offset >= r.record_offset and n.first_end <= ?1)"


typedef struct FactsQuery
{
	SQLiteQuery query;
	char sql[BUFSIZE];
	char watermark[17];
} FactsQuery;


static bool
facts_query(DatabaseCatalog *catalog, uint64_t watermark, FactsQuery *read,
			const char *filter, BindParam *params, int count)
{
	bool legacy = false;
	bool revisions = false;
	if (!facts_tables(catalog, &legacy, &revisions))
	{
		return false;
	}
	const char *rows = revisions && legacy ?
					   FACT_REVISION_READ " union all " FACT_LEGACY_READ
					   FACT_LEGACY_ACTIVE :
					   revisions ? FACT_REVISION_READ : legacy ? FACT_LEGACY_READ :
					   "select null as oid, null as fact, null as class, null as record_offset, "
					   "null as first_end where ?1 is null";
	sformat(read->sql, sizeof(read->sql), "select * from (%s) %s", rows, filter);
	sformat(read->watermark, sizeof(read->watermark), "%016" PRIX64, watermark);
	params[0] = (BindParam) {
		BIND_PARAMETER_TYPE_TEXT, "watermark", 0, read->watermark
	};
	return catalog_sql_prepare(catalog->db, read->sql, &read->query) &&
		   catalog_sql_bind(&read->query, params, count);
}


bool
facts_compare(DatabaseCatalog *catalog, PGSQL *target, const
			  SpoolRelationCursor *relations, uint64_t watermark)
{
	FactsQuery read = { 0 };
	BindParam params[1];
	if (!facts_check_version(target) ||
		!facts_query(catalog, watermark, &read, "order by oid, record_offset",
					 params, lengthof(params)))
	{
		return false;
	}
	int rc;
	bool ok = true;
	while ((rc = catalog_sql_step(&read.query)) == SQLITE_ROW)
	{
		if (!compare_record(target, relations, read.query.ppStmt))
		{
			ok = false;
			break;
		}
	}
	if (ok && rc != SQLITE_DONE)
	{
		log_error("Failed to read stored target facts: %s", sqlite3_errmsg(catalog->db));
		ok = false;
	}
	return catalog_sql_finalize(&read.query) && ok;
}


bool
facts_lookup(DatabaseCatalog *catalog, uint32_t oid, uint64_t recordOffset,
			 uint64_t watermark, RelationClass *class)
{
	FactsQuery read = { 0 };
	BindParam params[] = {
		{ 0 },
		{ BIND_PARAMETER_TYPE_INT64, "oid", oid, NULL },
		{ BIND_PARAMETER_TYPE_INT64, "record_offset", recordOffset, NULL }
	};
	if (!facts_query(catalog, watermark, &read,
					 "where oid = ?2 and record_offset = ?3 order by first_end desc limit 1",
					 params, lengthof(params)))
	{
		return false;
	}
	bool found = catalog_sql_step(&read.query) == SQLITE_ROW;
	if (found)
	{
		*class = sqlite3_column_int(read.query.ppStmt, 2);
	}
	else
	{
		log_error("Refusing to resume: target facts missing for relation %u at offset %"
				  PRIu64, oid, recordOffset);
	}
	return catalog_sql_finalize(&read.query) && found;
}


/* Old catalogs cannot prove which of two wire definitions was last used at W. */
static bool
facts_legacy_uncertain(const SpoolRelationCursor *relations, uint32_t oid,
					   uint64_t offset, const SpoolRelationRecord *record)
{
	const SpoolRelationEntry *entries = (const
										 SpoolRelationEntry *) relations->entries.data;
	for (int i = 0; i < relations->count &&
		 entries[i].offset < offset + SPOOL_RELATION_HEADER_SIZE; i++)
	{
		const SpoolRelationEntry *entry = &entries[i];
		const char *message = relations->bytes + entry->offset;
		int pos = 1;
		if (message[0] == 'R' && pgout_u32(message, &pos, entry->length) == oid &&
			(entry->length != record->length ||
			 memcmp(message, record->message, entry->length) != 0))
		{
			return true;
		}
	}
	return false;
}


bool
facts_restore(DatabaseCatalog *catalog, const SpoolRelationCursor *relations,
			  uint64_t watermark, uint64_t seq,
			  bool (*seed)(void *arg, uint32_t oid, uint64_t offset, bool uncertain),
			  void *arg)
{
	FactsQuery read = { 0 };
	BindParam params[1];
	if (!facts_query(catalog, watermark, &read,
					 "where first_end <= ?1 or first_end is null "
					 "order by oid, first_end, record_offset", params, lengthof(params)))
	{
		return false;
	}
	int rc = SQLITE_OK;
	bool ok = true;
	while (ok && (rc = catalog_sql_step(&read.query)) == SQLITE_ROW)
	{
		uint32_t oid = sqlite3_column_int64(read.query.ppStmt, 0);
		uint64_t offset = sqlite3_column_int64(read.query.ppStmt, 3);
		bool legacy = sqlite3_column_type(read.query.ppStmt, 4) == SQLITE_NULL;
		SpoolRelationRecord record = { 0 };
		ok = facts_relation_record(relations, oid, offset, &record) &&
			 (legacy || record.seq <= seq) &&
			 seed(arg, oid, offset, legacy && facts_legacy_uncertain(relations, oid,
																	 offset,
																	 &record));
		if (!ok && !legacy && record.seq > seq)
		{
			log_error("Refusing to resume: saved definition for relation %u "
					  "is past the checkpoint", oid);
		}
	}
	return catalog_sql_finalize(&read.query) && ok && rc == SQLITE_DONE;
}
