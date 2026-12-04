/*
 * src/bin/pgcopydb/dump_restore.c
 *     Implementation of a CLI to copy a database between two Postgres instances
 */

#include <errno.h>
#include <getopt.h>
#include <inttypes.h>
#include <sys/wait.h>
#include <unistd.h>

#include "postgres_fe.h"
#include "pqexpbuffer.h"
#include "dumputils.h"

#include "catalog.h"
#include "copydb.h"
#include "env_utils.h"
#include "file_utils.h"
#include "lock_utils.h"
#include "log.h"
#include "parson.h"
#include "parsing_utils.h"
#include "pidfile.h"
#include "schema.h"
#include "signals.h"
#include "string_utils.h"
#include "summary.h"


static bool copydb_append_table_hook(void *context, SourceTable *table);

static bool copydb_copy_database_properties_hook(void *ctx,
												 SourceProperty *property);

static bool copydb_write_restore_list_hook(void *ctx,
										   ArchiveContentItem *item);

static bool copydb_restore_replica_identity(CopyDataSpec *specs);

typedef struct CreateFKContext CreateFKContext;
typedef struct FKError FKError;

static bool copydb_write_fk_restore_list(CopyDataSpec *specs);
static bool copydb_create_fkey_hook(void *ctx, ArchiveContentItem *item);
static bool copydb_create_pending_fkey(CreateFKContext *context);
static bool copydb_exec_fkey_script(PGconn *connection, const char *sql,
									FKError *error);
static char * copydb_fkey_not_valid_sql(const char *sql);
static void copydb_strip_client_lines(char *sql, int serverVersion);
static bool copydb_fkey_exists(PGconn *connection, const char *name,
							   bool *exists);
static bool copydb_report_fkey_violation(const char *filename,
										 int dumpId,
										 const char *name,
										 FKError *error,
										 bool notValid,
										 FKError *notValidError);

static bool copydb_write_own_publications(CopyDataSpec *specs,
										  const char *snapshot);

typedef struct ExcludedExtensions
{
	SourceFilters *filters;
	SourceFilterExtensionList list;
	int builtins;
	int excludedBuiltins;
} ExcludedExtensions;

typedef struct ExtensionAcl
{
	char *name;
	int selected;
	int baseline;
	int mainCount;
	UT_hash_handle hh;
} ExtensionAcl;

typedef enum ExtensionAclPass
{
	EXTENSION_ACL_SELECTED,
	EXTENSION_ACL_BASELINE,
	EXTENSION_ACL_MAIN
} ExtensionAclPass;

static bool copydb_collect_excluded_extension(void *ctx, SourceExtension *ext);
static bool copydb_prepare_extension_acls(CopyDataSpec *specs, const char *snapshot);
static bool copydb_load_extension_acls(CopyDataSpec *specs, const char *mainList,
									   ExtensionAcl **acls);
static bool copydb_extension_acl_list_hook(void *ctx, ArchiveContentItem *item);

typedef struct ExtensionAclContext
{
	ExtensionAcl *acls;
	ExtensionAclPass mode;
} ExtensionAclContext;

static bool
copydb_has_extension_filter(SourceFilters *filters)
{
	return filters->excludeExtensionList.count > 0 ||
		   filters->includeOnlyExtensionList.count > 0;
}

static bool
copydb_collect_excluded_extension(void *ctx, SourceExtension *ext)
{
	ExcludedExtensions *selected = ctx;
	SourceFilterExtensionList *incl = &selected->filters->includeOnlyExtensionList;
	SourceFilterExtensionList *excl = &selected->filters->excludeExtensionList;
	bool keep = incl->count == 0;

	for (int i = 0; i < incl->count; i++)
	{
		if (streq(ext->extname, incl->array[i].extname))
		{
			keep = true;
		}
	}
	for (int i = 0; i < excl->count; i++)
	{
		if (streq(ext->extname, excl->array[i].extname))
		{
			keep = false;
		}
	}

	/* pg_dump uses FirstNormalObjectId as the initdb-object boundary. */
	if (ext->oid < 16384)
	{
		selected->builtins++;
		if (!keep)
		{
			selected->excludedBuiltins++;
		}
	}

	if (!keep)
	{
		size_t count = selected->list.count + 1;
		SourceFilterExtension *array =
			realloc(selected->list.array, count * sizeof(SourceFilterExtension));

		if (array == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}
		selected->list.array = array;
		strlcpy(array[selected->list.count].extname, ext->extname,
				sizeof(array[selected->list.count].extname));
		selected->list.count++;
	}
	return true;
}

static bool
copydb_excluded_extensions(CopyDataSpec *specs, ExcludedExtensions *selected)
{
	selected->filters = &specs->filters;
	if (!catalog_iter_s_extension(&specs->catalogs.filter, selected,
								  &copydb_collect_excluded_extension))
	{
		return false;
	}
	if (selected->excludedBuiltins > 0 &&
		selected->excludedBuiltins != selected->builtins)
	{
		log_error("Cannot safely distinguish ACLs of excluded and retained "
				  "built-in extensions");
		return false;
	}
	return true;
}

static bool
copydb_extension_acl_paths(CopyDataSpec *specs, char *dump, char *list,
						   char *baselineDump, char *baselineList)
{
	char *base = specs->dumpPaths.dumpFilename;
	if (snprintf(dump, MAXPGPATH, "%s.ext-acls.dump", base) >= MAXPGPATH ||
		snprintf(list, MAXPGPATH, "%s.ext-acls.list", base) >= MAXPGPATH ||
		snprintf(baselineDump, MAXPGPATH, "%s.ext-baseline.dump", base) >= MAXPGPATH ||
		snprintf(baselineList, MAXPGPATH, "%s.ext-baseline.list", base) >= MAXPGPATH)
	{
		log_error("Extension ACL archive path is too long");
		return false;
	}
	return true;
}

static bool
copydb_prepare_extension_acls(CopyDataSpec *specs, const char *snapshot)
{
	if (!copydb_has_extension_filter(&specs->filters))
	{
		return true;
	}
	if (snapshot == NULL || IS_EMPTY_STRING_BUFFER(snapshot))
	{
		log_error("Extension filtering requires a shared source snapshot to "
				  "identify member ACLs safely");
		return false;
	}

	ExcludedExtensions selected = { 0 };
	char dump[MAXPGPATH], list[MAXPGPATH], baseDump[MAXPGPATH], baseList[MAXPGPATH];
	SourceFilterExtensionList empty = { 0 };

	if (!copydb_excluded_extensions(specs, &selected) ||
		!copydb_extension_acl_paths(specs, dump, list, baseDump, baseList))
	{
		return false;
	}
	if (selected.list.count == 0)
	{
		return write_file("", 0, list) && write_file("", 0, baseList);
	}
	if (!pg_dump_extension_acls(&specs->pgPaths, &specs->connStrings, snapshot,
								&selected.list, dump) ||
		!pg_restore_list(&specs->pgPaths, dump, list) ||
		!pg_dump_extension_acls(&specs->pgPaths, &specs->connStrings, snapshot,
								&empty, baseDump) ||
		!pg_restore_list(&specs->pgPaths, baseDump, baseList))
	{
		log_error("Failed to collect ACLs of excluded extensions");
		return false;
	}
	return true;
}

static bool
copydb_extension_acl_list_hook(void *ctx, ArchiveContentItem *item)
{
	ExtensionAclContext *context = ctx;
	ExtensionAcl *acl = NULL;

	if (item->desc != ARCHIVE_TAG_ACL || item->rawRestoreListName == NULL)
	{
		return true;
	}
	HASH_FIND_STR(context->acls, item->rawRestoreListName, acl);
	if (acl == NULL && context->mode == EXTENSION_ACL_SELECTED)
	{
		acl = calloc(1, sizeof(ExtensionAcl));
		if (acl == NULL || (acl->name = strdup(item->rawRestoreListName)) == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}
		HASH_ADD_KEYPTR(hh, context->acls, acl->name, strlen(acl->name), acl);
	}
	if (acl != NULL)
	{
		switch (context->mode)
		{
			case EXTENSION_ACL_SELECTED:
				acl->selected++;
				break;
			case EXTENSION_ACL_BASELINE:
				acl->baseline++;
				break;
			case EXTENSION_ACL_MAIN:
				acl->mainCount++;
				break;
		}
	}
	return true;
}

static bool
copydb_load_extension_acls(CopyDataSpec *specs, const char *mainList,
						   ExtensionAcl **acls)
{
	if (!copydb_has_extension_filter(&specs->filters))
	{
		return true;
	}

	ExcludedExtensions selected = { 0 };
	char dump[MAXPGPATH], list[MAXPGPATH], baseDump[MAXPGPATH], baseList[MAXPGPATH];
	ExtensionAclContext context = { 0 };

	if (!copydb_excluded_extensions(specs, &selected) ||
		!copydb_extension_acl_paths(specs, dump, list, baseDump, baseList))
	{
		return false;
	}
	if (!file_exists(list) || !file_exists(baseList))
	{
		log_error("Extension ACL inventory is missing; start a fresh schema dump");
		return false;
	}
	if (!archive_iter_toc(list, &context, &copydb_extension_acl_list_hook))
	{
		return false;
	}
	/* pg_dump emits initdb extension ACLs even without -e. */
	if (selected.excludedBuiltins == 0)
	{
		context.mode = EXTENSION_ACL_BASELINE;
		if (!archive_iter_toc(baseList, &context, &copydb_extension_acl_list_hook))
		{
			return false;
		}
	}
	context.mode = EXTENSION_ACL_MAIN;
	if (!archive_iter_toc(mainList, &context, &copydb_extension_acl_list_hook))
	{
		return false;
	}
	ExtensionAcl *acl, *tmp;
	HASH_ITER(hh, context.acls, acl, tmp)
	{
		int excluded = acl->selected - acl->baseline;
		if (excluded <= 0)
		{
			HASH_DEL(context.acls, acl);
			continue;
		}
		/* The text list can give different objects the same displayed name. */
		if (acl->mainCount > excluded)
		{
			log_error("Ambiguous pg_restore ACL identity \"%s\"; refusing to "
					  "discard an unrelated ACL", acl->name);
			return false;
		}
	}
	*acls = context.acls;
	return true;
}


/*
 * copydb_objectid_has_been_processed_already returns true when the given
 * target object OID is found in our SQLite summary catalogs. This only applies
 * to indexes or constraints, as TABLE DATA is not part of either the
 * --pre-data parts of the schema nor the --post-data parts of the schema.
 */
bool
copydb_objectid_has_been_processed_already(CopyDataSpec *specs,
										   ArchiveContentItem *item)
{
	DatabaseCatalog *sourceDB = &(specs->catalogs.source);

	uint32_t oid = item->objectOid;

	switch (item->desc)
	{
		case ARCHIVE_TAG_INDEX:
		{
			SourceIndex index = { .indexOid = oid };
			CopyIndexSpec indexSpecs = { .sourceIndex = &index };

			if (!summary_lookup_index(sourceDB, &indexSpecs))
			{
				/* errors have aleady been logged */
				return false;
			}

			return indexSpecs.summary.doneTime > 0;
		}

		case ARCHIVE_TAG_CONSTRAINT:
		{
			SourceIndex index = { .constraintOid = oid };
			CopyIndexSpec indexSpecs = { .sourceIndex = &index };

			if (!summary_lookup_constraint(sourceDB, &indexSpecs))
			{
				/* errors have aleady been logged */
				return false;
			}

			return indexSpecs.summary.doneTime > 0;
		}

		/* we don't have internal pgcopydb support for other objects */
		default:
		{
			return false;
		}
	}

	/* keep compiler happy */
	return false;
}


/*
 * copydb_dump_source_schema uses pg_dump -Fc --schema --schema-only
 * to dump the source database schema to file.
 */
bool
copydb_dump_source_schema(CopyDataSpec *specs,
						  const char *snapshot)
{
	DatabaseCatalog *sourceDB = &(specs->catalogs.source);

	if (specs->runState.schemaDumpIsDone)
	{
		log_info("Skipping pg_dump for pre-data/post-data section, "
				 "done on a previous run");
		return true;
	}

	if (!summary_start_timing(sourceDB, TIMING_SECTION_DUMP_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	if (file_exists(specs->dumpPaths.dumpFilename))
	{
		log_info("Skipping source schema dump, "
				 "as \"%s\" already exists",
				 specs->dumpPaths.dumpFilename);
	}
	else if (!copydb_write_own_publications(specs, snapshot) ||
			 !copydb_prepare_extension_acls(specs, snapshot) ||
			 !pg_dump_db(&(specs->pgPaths),
						 &(specs->connStrings),
						 snapshot,
						 &(specs->filters),
						 &(specs->catalogs.filter),
						 specs->dumpPaths.dumpFilename))
	{
		/* errors have already been logged */
		return false;
	}

	if (!summary_stop_timing(sourceDB, TIMING_SECTION_DUMP_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * copydb_target_prepare_schema restores the schema.dump file into the target
 * database.
 */
bool
copydb_target_prepare_schema(CopyDataSpec *specs)
{
	DatabaseCatalog *sourceDB = &(specs->catalogs.source);

	if (!file_exists(specs->dumpPaths.dumpFilename))
	{
		log_fatal("File \"%s\" does not exists", specs->dumpPaths.dumpFilename);
		return false;
	}

	if (specs->runState.schemaPreDataHasBeenRestored)
	{
		log_info("Skipping pg_restore for pre-data section, "
				 "done on a previous run");
		return true;
	}

	if (!summary_start_timing(sourceDB, TIMING_SECTION_PREPARE_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * First restore the database properties (ALTER DATABASE SET).
	 */
	if (!copydb_copy_database_properties(specs))
	{
		log_error("Failed to restore the database properties, "
				  "see above for details");
		return false;
	}

	/*
	 * When --requirements is given, use a two-pass approach so that extension
	 * namespaces exist before the extensions themselves are created, and
	 * extensions exist before pg_restore creates objects that depend on their
	 * types (e.g. PostGIS geometry columns):
	 *
	 *   Pass 1: restore schemas only → namespaces created with correct
	 *           ownership and grants.
	 *   Then:   create pinned extensions (schemas already exist).
	 *   Pass 2: restore everything except schemas and extensions → tables,
	 *           functions, etc. can reference extension types.
	 *
	 * Without --requirements, a single pg_restore pass suffices: extensions
	 * are either handled by pg_restore (skipExtensions=false) or skipped
	 * entirely (skipExtensions=true).
	 */
	if (specs->extRequirements != NULL)
	{
		if (!copydb_write_schemas_restore_list(specs))
		{
			log_error("Failed to prepare the schemas-only pg_restore list, "
					  "see above for details");
			return false;
		}

		specs->restoreOptions.section = PG_RESTORE_SECTION_PRE_DATA;
		if (!pg_restore_db(&(specs->pgPaths),
						   &(specs->connStrings),
						   &(specs->filters),
						   specs->dumpPaths.dumpFilename,
						   specs->dumpPaths.schemaListFilename,
						   specs->restoreOptions))
		{
			log_error("Failed to restore schemas (first pass), "
					  "see above for details");
			return false;
		}
	}

	if (!copydb_create_pinned_extensions(specs))
	{
		log_error("Failed to create extensions with version pinning, "
				  "see above for details");
		return false;
	}

	/*
	 * Now prepare the pg_restore --use-list file.  When --requirements is
	 * used, SCHEMA entries are skipped here because they were already restored
	 * in the first pass above.
	 */
	if (!copydb_write_restore_list(specs, PG_DUMP_SECTION_PRE_DATA))
	{
		log_error("Failed to prepare the pg_restore --use-list catalogs, "
				  "see above for details");
		return false;
	}

	/*
	 * pg_restore --clean --if-exists gets easily confused when dealing with
	 * partial schema information, such as when using only section=pre-data, or
	 * when using the --use-list option as we do here.
	 *
	 * As a result, we implement --drop-if-exists our own way first, with a big
	 * DROP IF EXISTS ... CASCADE statement that includes all our target tables.
	 */
	if (specs->restoreOptions.dropIfExists)
	{
		if (!copydb_target_drop_tables(specs))
		{
			/* errors have already been logged */
			return false;
		}
	}

	specs->restoreOptions.section = PG_RESTORE_SECTION_PRE_DATA;
	if (!pg_restore_db(&(specs->pgPaths),
					   &(specs->connStrings),
					   &(specs->filters),
					   specs->dumpPaths.dumpFilename,
					   specs->dumpPaths.preListFilename,
					   specs->restoreOptions))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Some extensions such as timescaledb need a pre data step.
	 */
	if (!copydb_prepare_extensions_restore(specs))
	{
		log_error("Failed to call pg_restore preparation steps for extensions, "
				  "see above for details");
		return false;
	}

	if (!summary_stop_timing(sourceDB, TIMING_SECTION_PREPARE_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


typedef struct CopyPropertiesContext
{
	CopyDataSpec *specs;
	PGSQL *dst;
} CopyPropertiesContext;


/*
 * copydb_copy_database_properties uses ALTER DATABASE SET commands to set the
 * properties on the target database to look the same way as on the source
 * database.
 */
bool
copydb_copy_database_properties(CopyDataSpec *specs)
{
	const char *s_dbname = specs->connStrings.safeSourcePGURI.uriParams.dbname;

	PGSQL dst = { 0 };

	if (!pgsql_init(&dst, specs->connStrings.target_pguri, PGSQL_CONN_TARGET))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pgsql_begin(&dst))
	{
		/* errors have already been logged */
		return false;
	}

	DatabaseCatalog *sourceDB = &(specs->catalogs.source);

	CopyPropertiesContext context = {
		.specs = specs,
		.dst = &dst
	};

	if (!catalog_iter_s_database_guc(sourceDB,
									 s_dbname,
									 &context,
									 &copydb_copy_database_properties_hook))
	{
		/* errors have already been logged */
		(void) pgsql_rollback(&dst);
		return false;
	}

	if (!pgsql_commit(&dst))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * copydb_copy_database_properties_hook is an iterator callback function.
 */
static bool
copydb_copy_database_properties_hook(void *ctx, SourceProperty *property)
{
	CopyPropertiesContext *context = (CopyPropertiesContext *) ctx;

	CopyDataSpec *specs = context->specs;

	PGSQL *dst = context->dst;
	PGconn *conn = dst->connection;

	char *t_dbname = specs->connStrings.safeTargetPGURI.uriParams.dbname;
	char *t_escaped_dbname = pgsql_escape_identifier(dst, t_dbname);

	if (t_escaped_dbname == NULL)
	{
		/* errors are already logged */
		return false;
	}

	/*
	 * ALTER ROLE rolname IN DATABASE datname SET ...
	 */
	if (property->roleInDatabase)
	{
		DatabaseCatalog *targetDB = &(specs->catalogs.target);

		SourceRole *role = (SourceRole *) calloc(1, sizeof(SourceRole));

		if (role == NULL)
		{
			log_error(ALLOCATION_FAILED_ERROR);
			return false;
		}

		if (!catalog_lookup_s_role_by_name(targetDB, property->rolname, role))
		{
			/* errors have already been logged */
			return false;
		}

		if (role->oid > 0)
		{
			PQExpBuffer command = createPQExpBuffer();

			makeAlterConfigCommand(conn, property->setconfig,
								   "ROLE", property->rolname,
								   "DATABASE",
								   t_escaped_dbname,
								   command);

			/* chomp the \n */
			if (command->data[command->len - 1] == '\n')
			{
				command->data[command->len - 1] = '\0';
			}

			log_info("%s", command->data);

			if (!pgsql_execute(dst, command->data))
			{
				/* errors have already been logged */
				return false;
			}

			destroyPQExpBuffer(command);
		}
		else
		{
			log_warn("Skipping database properties for role %s which "
					 "does not exists on the target database",
					 property->rolname);
		}
	}

	/*
	 * ALTER DATABASE datname SET ...
	 */
	else
	{
		bool exists = false;

		if (!pgsql_configuration_exists(dst, property->setconfig, &exists))
		{
			/* errors have already been logged */
			return false;
		}

		if (!exists)
		{
			log_warn("Skipping database property %s which "
					 "does not exists on the target database",
					 property->setconfig);
			return true;
		}

		PQExpBuffer command = createPQExpBuffer();

		makeAlterConfigCommand(conn, property->setconfig,
							   "DATABASE", t_escaped_dbname,
							   NULL, NULL,
							   command);

		if (command->data[command->len - 1] == '\n')
		{
			command->data[command->len - 1] = '\0';
		}

		log_info("%s", command->data);

		if (!pgsql_execute(dst, command->data))
		{
			/* errors have already been logged */
			return false;
		}

		destroyPQExpBuffer(command);
	}

	return true;
}


typedef struct DropTableContext
{
	PQExpBuffer query;
	uint64_t tableIndex;
} DropTableContext;

/*
 * copydb_target_drop_tables prepares and executes a SQL query that prepares
 * our target database by means of a DROP IF EXISTS ... CASCADE statement that
 * includes all our target tables.
 */
bool
copydb_target_drop_tables(CopyDataSpec *specs)
{
	DatabaseCatalog *sourceDB = &(specs->catalogs.source);
	CatalogStats stats = { 0 };

	if (!catalog_stats(sourceDB, &stats))
	{
		/* errors have already been logged */
		return false;
	}

	if (stats.count.tables == 0)
	{
		log_info("No tables to migrate, skipping drop tables "
				 "on the target database");
		return true;
	}

	log_info("Drop tables on the target database, per --drop-if-exists");

	PQExpBuffer query = createPQExpBuffer();

	DropTableContext context = { .query = query, .tableIndex = 0 };

	appendPQExpBufferStr(query, "DROP TABLE IF EXISTS");

	if (!catalog_iter_s_table(sourceDB, &context, &copydb_append_table_hook))
	{
		log_error("Failed to create DROP IF EXISTS query: "
				  "see above for details");
		destroyPQExpBuffer(query);
		return false;
	}

	appendPQExpBufferStr(query, " CASCADE");

	/* memory allocation could have failed while building string */
	if (PQExpBufferBroken(query))
	{
		log_error("Failed to create DROP IF EXISTS query: out of memory");
		destroyPQExpBuffer(query);
		return false;
	}

	log_notice("%s", query->data);

	PGSQL dst = { 0 };

	if (!pgsql_init(&dst, specs->connStrings.target_pguri, PGSQL_CONN_TARGET))
	{
		/* errors have already been logged */
		destroyPQExpBuffer(query);
		return false;
	}

	if (!pgsql_execute(&dst, query->data))
	{
		/* errors have already been logged */
		destroyPQExpBuffer(query);
		return false;
	}

	destroyPQExpBuffer(query);

	return true;
}


/*
 * copydb_append_table_hook is an iterator callback function.
 */
static bool
copydb_append_table_hook(void *ctx, SourceTable *table)
{
	if (table == NULL)
	{
		log_error("BUG: copydb_append_table_hook called with a NULL table");
		return false;
	}

	DropTableContext *context = (DropTableContext *) ctx;

	appendPQExpBuffer(context->query, "%s %s.%s",
					  context->tableIndex++ == 0 ? " " : ",",
					  table->nspname,
					  table->relname);

	return true;
}


/*
 * copydb_target_finalize_schema finalizes the schema after all the data has
 * been copied over, and after indexes and their constraints have been created
 * too.
 */
bool
copydb_target_finalize_schema(CopyDataSpec *specs)
{
	DatabaseCatalog *sourceDB = &(specs->catalogs.source);

	if (!file_exists(specs->dumpPaths.dumpFilename))
	{
		log_fatal("File \"%s\" does not exists", specs->dumpPaths.dumpFilename);
		return false;
	}

	if (specs->runState.schemaPostDataHasBeenRestored)
	{
		log_info("Skipping pg_restore for --section=post-data, "
				 "done on a previous run");
		return true;
	}

	if (!summary_start_timing(sourceDB, TIMING_SECTION_FINALIZE_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	if (!copydb_write_restore_list(specs, PG_DUMP_SECTION_POST_DATA))
	{
		log_error("Failed to prepare the pg_restore --use-list catalogs, "
				  "see above for details");
		return false;
	}

	specs->restoreOptions.section = PG_RESTORE_SECTION_POST_DATA;
	if (!pg_restore_db(&(specs->pgPaths),
					   &(specs->connStrings),
					   &(specs->filters),
					   specs->dumpPaths.dumpFilename,
					   specs->dumpPaths.postListFilename,
					   specs->restoreOptions))
	{
		/* errors have already been logged */
		return false;
	}

	/* with WAL workers, the foreign keys wait for endpos */
	if (copydb_fk_violations_tolerated() &&
		!(specs->follow && specs->walWorkers > 1) &&
		!copydb_target_create_fkeys(specs, specs->restoreOptions))
	{
		/* errors have already been logged */
		return false;
	}

	if (!copydb_restore_replica_identity(specs))
	{
		log_error("Failed to restore REPLICA IDENTITY USING INDEX, "
				  "see above for details");
		return false;
	}

	/*
	 * Some extensions such as timescaledb need a post restore step.
	 */
	if (!copydb_finalize_extensions_restore(specs))
	{
		log_error("Failed to call pg_restore preparation steps for extensions, "
				  "see above for details");
		return false;
	}

	if (!summary_stop_timing(sourceDB, TIMING_SECTION_FINALIZE_SCHEMA))
	{
		/* errors have already been logged */
		return false;
	}

	return true;
}


/*
 * pg_dump attaches REPLICA IDENTITY USING INDEX to the INDEX or CONSTRAINT
 * archive entry, which we skip when we built that index ourselves.
 */
static bool
copydb_restore_replica_identity_hook(void *ctx, SourceIndex *index)
{
	PGSQL *dst = (PGSQL *) ctx;

	if (!index->isReplicaIdentity)
	{
		return true;
	}

	char sql[BUFSIZE] = { 0 };

	sformat(sql, sizeof(sql),
			"ALTER TABLE ONLY %s REPLICA IDENTITY USING INDEX %s",
			index->tableQname,
			index->indexRelname);

	log_notice("%s", sql);

	return pgsql_execute(dst, sql);
}


/*
 * copydb_restore_replica_identity runs once after post-data rather than in the
 * index workers, because the ALTER TABLE takes an AccessExclusiveLock. It is
 * idempotent, so a resumed run may repeat it.
 */
static bool
copydb_restore_replica_identity(CopyDataSpec *specs)
{
	PGSQL dst = { 0 };

	if (!pgsql_init(&dst, specs->connStrings.target_pguri, PGSQL_CONN_TARGET))
	{
		/* errors have already been logged */
		return false;
	}

	bool success = catalog_iter_s_index(&(specs->catalogs.source),
										&dst,
										&copydb_restore_replica_identity_hook);

	(void) pgsql_finish(&dst);

	return success;
}


typedef struct RestoreListContext
{
	CopyDataSpec *specs;
	FILE *outStream;
	bool schemasOnly;   /* write only SCHEMA entries (first pass) */
	bool fkOnly;        /* write only foreign keys, after endpos */
	bool separateFK;    /* leave foreign keys out, created one at a time */
	bool prevIsFK;      /* the previous entry is an FK CONSTRAINT */
	CatalogObject *ownPublications; /* this run's follow made them on the source */
	int ownPublicationCount;
	ExtensionAcl *excludedExtensionAcls;
} RestoreListContext;


/*
 * copydb_write_own_publications writes the archive objects of the publications
 * follow created on the source, read in the snapshot of pg_dump: post-data
 * may run after a published table has been dropped from the source catalog.
 */
static bool
copydb_write_own_publications(CopyDataSpec *specs, const char *snapshot)
{
	ReplicationSlot slot = { 0 };
	bool walWorkers = specs->walWorkers > 1;

	if (!specs->follow)
	{
		return true;
	}

	if (!catalog_read_replication_slot(&(specs->catalogs.source), &slot))
	{
		/* errors have already been logged */
		return false;
	}

	char *name = walWorkers ? slot.slotName : slot.publicationName;

	/* a --publication given by the user is the user's own object */
	if (slot.plugin != STREAM_PLUGIN_PGOUTPUT ||
		(!walWorkers && !slot.publicationAutoManaged) ||
		IS_EMPTY_STRING_BUFFER(name))
	{
		return true;
	}

	PGSQL src = { 0 };
	CatalogObject *objects = NULL;
	int count = 0;

	bool success =
		pgsql_init(&src, specs->connStrings.source_pguri, PGSQL_CONN_SOURCE) &&
		pgsql_begin(&src) &&
		pgsql_set_transaction(&src, ISOLATION_REPEATABLE_READ, true, true) &&
		(IS_EMPTY_STRING_BUFFER(snapshot) ||
		 pgsql_set_snapshot(&src, (char *) snapshot)) &&
		pgsql_list_publication_objects(&src, name, walWorkers, &objects, &count) &&
		pgsql_commit(&src);

	pgsql_finish(&src);

	if (!success)
	{
		log_error("Failed to list the publications that pgcopydb created "
				  "on the source");
		free(objects);
		return false;
	}

	if (count == 0)
	{
		log_warn("Failed to find the publications that pgcopydb created on "
				 "the source, post-data restores them on the target");
	}

	PQExpBuffer buf = createPQExpBuffer();

	for (int i = 0; i < count; i++)
	{
		appendPQExpBuffer(buf, "%u %u\n", objects[i].catOid, objects[i].objOid);
	}

	free(objects);

	if (PQExpBufferBroken(buf))
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(buf);
		return false;
	}

	success = write_file(buf->data, buf->len, specs->dumpPaths.ownPubsFilename);

	destroyPQExpBuffer(buf);

	return success;
}


/*
 * copydb_read_own_publications reads the file of copydb_write_own_publications,
 * which a dump taken without follow and pgoutput does not have.
 */
static bool
copydb_read_own_publications(CopyDataSpec *specs, RestoreListContext *context)
{
	char *filename = specs->dumpPaths.ownPubsFilename;
	char *contents = NULL;
	long size = 0;
	LinesBuffer lbuf = { 0 };

	if (!specs->follow || !file_exists(filename))
	{
		return true;
	}

	if (!read_file(filename, &contents, &size) || !splitLines(&lbuf, contents))
	{
		/* errors have already been logged */
		free(contents);
		return false;
	}

	/* one more slot keeps calloc away from a zero size */
	context->ownPublications = calloc(lbuf.count + 1, sizeof(CatalogObject));

	bool success = context->ownPublications != NULL;

	if (!success)
	{
		log_error(ALLOCATION_FAILED_ERROR);
	}

	for (uint64_t i = 0; success && i < lbuf.count; i++)
	{
		CatalogObject *object = &(context->ownPublications[i]);
		char *sep = strchr(lbuf.lines[i], ' ');

		if (sep != NULL)
		{
			*sep = '\0';
		}

		success = sep != NULL &&
				  stringToUInt32(lbuf.lines[i], &(object->catOid)) &&
				  stringToUInt32(sep + 1, &(object->objOid));

		if (!success)
		{
			log_error("Failed to parse line %lld of file \"%s\"",
					  (long long) i + 1,
					  filename);
		}
	}

	context->ownPublicationCount = success ? lbuf.count : 0;

	free(lbuf.lines);
	free(contents);

	return success;
}


static int
catalog_object_cmp(const void *a, const void *b)
{
	const CatalogObject *x = (const CatalogObject *) a;
	const CatalogObject *y = (const CatalogObject *) b;

	if (x->catOid != y->catOid)
	{
		return x->catOid < y->catOid ? -1 : 1;
	}

	return x->objOid < y->objOid ? -1 : x->objOid > y->objOid ? 1 : 0;
}


/*
 * copydb_write_restore_list fetches the pg_restore --list output, parses it,
 * and then writes it again to file and applies the filtering to the archive
 * catalog that is meant to be used as pg_restore --use-list argument.
 */
bool
copydb_write_restore_list(CopyDataSpec *specs, PostgresDumpSection section)
{
	char *dumpFilename = NULL;
	char *listFilename = NULL;
	char *listOutFilename = NULL;

	switch (section)
	{
		case PG_DUMP_SECTION_PRE_DATA:
		{
			dumpFilename = specs->dumpPaths.dumpFilename;
			listFilename = specs->dumpPaths.preListFilename;
			listOutFilename = specs->dumpPaths.preListOutFilename;
			break;
		}

		case PG_DUMP_SECTION_POST_DATA:
		{
			dumpFilename = specs->dumpPaths.dumpFilename;
			listFilename = specs->dumpPaths.postListFilename;
			listOutFilename = specs->dumpPaths.postListOutFilename;
			break;
		}

		default:
		{
			log_error("BUG: copydb_write_restore_list: "
					  "unknown pg_dump section %d",
					  section);
			return false;
		}
	}

	/*
	 * The schema.dump archive file contains all the objects to create in the
	 * target database. We want to filter out the schemas and tables excluded
	 * from the filtering setup.
	 *
	 * This archive file also contains all the objects to create once the
	 * table data has been copied over. It contains in particular the
	 * constraints and indexes that we have already built concurrently in the
	 * previous step, so we want to filter those out.
	 *
	 * Here's how to filter out some objects with pg_restore:
	 *
	 *   1. pg_restore -f post.list --list schema.dump
	 *   2. edit post.list to comment out lines and save as filtered.list
	 *   3. pg_restore --section post-data --use-list filtered.list schema.dump
	 */
	if (!pg_restore_list(&(specs->pgPaths),
						 dumpFilename,
						 listOutFilename))
	{
		/* errors have already been logged */
		return false;
	}

	/* edit our post.list file now */
	FILE *out = fopen_with_umask(listFilename, "ab", FOPEN_FLAGS_A, 0644);

	if (out == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	RestoreListContext context = {
		.specs = specs,
		.outStream = out,
		.separateFK = section == PG_DUMP_SECTION_POST_DATA &&
					  copydb_fk_violations_tolerated()
	};

	if (!copydb_load_extension_acls(specs, listOutFilename,
									&context.excludedExtensionAcls))
	{
		(void) fclose(out);
		return false;
	}

	/* pg_dump puts publications in post-data */
	if (section == PG_DUMP_SECTION_POST_DATA &&
		!copydb_read_own_publications(specs, &context))
	{
		log_error("Failed to read the publications that pgcopydb created "
				  "on the source");
		free(context.ownPublications);
		(void) fclose(out);
		return false;
	}

	bool success = archive_iter_toc(listOutFilename,
									&context,
									copydb_write_restore_list_hook);

	free(context.ownPublications);

	if (!success)
	{
		log_error("Failed to prepare the pg_restore list file, "
				  "see above for details");
		return false;
	}

	if (fclose(out) == EOF)
	{
		log_error("Failed to write file \"%s\"", listFilename);
		return false;
	}

	return true;
}


/*
 * copydb_write_schemas_restore_list writes a pg_restore --use-list file that
 * contains only SCHEMA entries from the pre-data section.  This is used as the
 * first pass when --requirements is active: pg_restore runs with this list to
 * create all schemas (with correct ownership and grants), after which
 * copydb_create_pinned_extensions can safely create extensions into those
 * schemas without needing to pre-create them itself.
 */
bool
copydb_write_schemas_restore_list(CopyDataSpec *specs)
{
	char *dumpFilename = specs->dumpPaths.dumpFilename;
	char *listOutFilename = specs->dumpPaths.preListOutFilename;
	char *listFilename = specs->dumpPaths.schemaListFilename;

	if (!pg_restore_list(&(specs->pgPaths), dumpFilename, listOutFilename))
	{
		/* errors have already been logged */
		return false;
	}

	FILE *out = fopen_with_umask(listFilename, "ab", FOPEN_FLAGS_A, 0644);

	if (out == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	RestoreListContext context = {
		.specs = specs,
		.outStream = out,
		.schemasOnly = true
	};

	if (!archive_iter_toc(listOutFilename,
						  &context,
						  copydb_write_restore_list_hook))
	{
		log_error("Failed to prepare the schemas-only pg_restore list file, "
				  "see above for details");
		(void) fclose(out);
		return false;
	}

	if (fclose(out) == EOF)
	{
		log_error("Failed to write file \"%s\"", listFilename);
		return false;
	}

	return true;
}


/*
 * copydb_target_restore_fkeys creates the foreign keys that post-data left out
 * for WAL workers. --clean --if-exists drops the ones an interrupted pass made
 * before creating them again, and the done file skips the pass on a rerun.
 */
bool
copydb_target_restore_fkeys(CopyDataSpec *specs)
{
	DumpPaths *paths = &(specs->dumpPaths);

	if (file_exists(paths->fkDoneFilename))
	{
		log_info("Skipping foreign keys, created on a previous run");
		return true;
	}

	RestoreOptions options = specs->restoreOptions;

	options.dropIfExists = true;
	options.section = PG_RESTORE_SECTION_POST_DATA;

	log_info("Creating the foreign keys, every WAL worker reached endpos");

	if (copydb_fk_violations_tolerated())
	{
		if (!copydb_target_create_fkeys(specs, options))
		{
			/* errors have already been logged */
			return false;
		}

		return write_file("", 0, paths->fkDoneFilename);
	}

	if (!copydb_write_fk_restore_list(specs))
	{
		/* errors have already been logged */
		return false;
	}

	if (!pg_restore_db(&(specs->pgPaths),
					   &(specs->connStrings),
					   &(specs->filters),
					   paths->dumpFilename,
					   paths->fkListFilename,
					   options))
	{
		/* errors have already been logged */
		return false;
	}

	return write_file("", 0, paths->fkDoneFilename);
}


/*
 * copydb_write_fk_restore_list writes the pg_restore --use-list file of the
 * foreign keys of post-data, and the comments pg_dump attaches to them.
 */
static bool
copydb_write_fk_restore_list(CopyDataSpec *specs)
{
	DumpPaths *paths = &(specs->dumpPaths);

	if (!file_exists(paths->dumpFilename))
	{
		log_fatal("Failed to create the foreign keys: "
				  "file \"%s\" does not exist",
				  paths->dumpFilename);
		return false;
	}

	if (!pg_restore_list(&(specs->pgPaths),
						 paths->dumpFilename,
						 paths->postListOutFilename))
	{
		/* errors have already been logged */
		return false;
	}

	FILE *out = fopen_with_umask(paths->fkListFilename, "wb", FOPEN_FLAGS_W, 0644);

	if (out == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	RestoreListContext context = {
		.specs = specs,
		.outStream = out,
		.fkOnly = true
	};

	if (!archive_iter_toc(paths->postListOutFilename,
						  &context,
						  copydb_write_restore_list_hook))
	{
		log_error("Failed to prepare the foreign keys pg_restore list file, "
				  "see above for details");
		(void) fclose(out);
		return false;
	}

	if (fclose(out) == EOF)
	{
		log_error("Failed to write file \"%s\"", paths->fkListFilename);
		return false;
	}

	return true;
}


/*
 * copydb_fk_violations_tolerated returns false when PGCOPYDB_FAIL_ON_FK_VIOLATION
 * is true: then post-data restores the foreign keys in its one transaction, as
 * before, and a single violating row fails the restore.
 */
bool
copydb_fk_violations_tolerated(void)
{
	char value[BUFSIZE] = { 0 };
	bool fail = false;

	if (!env_exists(PGCOPYDB_FAIL_ON_FK_VIOLATION))
	{
		return true;
	}

	if (!get_env_copy(PGCOPYDB_FAIL_ON_FK_VIOLATION, value, sizeof(value)) ||
		!parse_bool(value, &fail))
	{
		log_warn("Ignoring %s=\"%s\": not a boolean",
				 PGCOPYDB_FAIL_ON_FK_VIOLATION,
				 value);
		return true;
	}

	return !fail;
}


struct CreateFKContext
{
	CopyDataSpec *specs;
	RestoreOptions options;
	PGconn *connection;

	int fkDumpId;           /* the foreign key waiting for its comment */
	int commentDumpId;      /* 0 when pg_dump wrote no comment for it */
	char *fkName;           /* restoreListName of the foreign key */

	int created;
	int existing;
	int notValid;
	int notCreated;
};


struct FKError
{
	char sqlstate[SQLSTATE_LENGTH];
	char *message;
	char *detail;
	bool connectionLost;
};


/*
 * copydb_target_create_fkeys creates the foreign keys of post-data in one
 * pg_restore pass with --jobs. When that pass fails, the foreign keys that it
 * did not create are created one at a time, each with its comment in its own
 * transaction. A foreign key that rows of the target violate is created NOT
 * VALID instead: new rows are checked, and
 * the violation is logged and written to the fkeys-violated.json file. Where
 * NOT VALID is refused, as on a partitioned table before Postgres 18, the
 * foreign key is reported and left out. Any other error fails, as before.
 */
bool
copydb_target_create_fkeys(CopyDataSpec *specs, RestoreOptions options)
{
	DumpPaths *paths = &(specs->dumpPaths);

	if (!copydb_write_fk_restore_list(specs))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Without a violation, one pg_restore pass with --jobs creates every
	 * foreign key, as fast as before. When it fails, the foreign keys it made
	 * stay, and the pass below creates the missing ones one at a time.
	 */
	if (pg_restore_db(&(specs->pgPaths),
					  &(specs->connStrings),
					  &(specs->filters),
					  paths->dumpFilename,
					  paths->fkListFilename,
					  options))
	{
		return true;
	}

	log_warn("Failed to create all the foreign keys in one pg_restore pass, "
			 "creating the missing ones one at a time");

	/* the first pass dropped what was there, keep what it made */
	options.dropIfExists = false;

	PGSQL dst = { 0 };

	if (!pgsql_init(&dst, specs->connStrings.target_pguri, PGSQL_CONN_TARGET))
	{
		/* errors have already been logged */
		return false;
	}

	PGconn *connection = pgsql_open_connection(&dst);

	if (connection == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	CreateFKContext context = {
		.specs = specs,
		.options = options,
		.connection = connection
	};

	bool success = archive_iter_toc(paths->fkListFilename,
									&context,
									copydb_create_fkey_hook) &&
				   copydb_create_pending_fkey(&context);

	(void) pgsql_finish(&dst);
	free(context.fkName);

	if (!success)
	{
		log_error("Failed to create the foreign keys, see above for details");
		return false;
	}

	log_info("Created %d foreign keys one at a time, %d already existed",
			 context.created,
			 context.existing);

	if (context.notValid > 0 || context.notCreated > 0)
	{
		log_warn("Foreign keys violated by rows of the target: "
				 "%d created NOT VALID, %d not created, see \"%s\"; "
				 "fix those rows, then run ALTER TABLE ... VALIDATE CONSTRAINT",
				 context.notValid,
				 context.notCreated,
				 paths->fkViolationsFilename);
	}

	return true;
}


/*
 * copydb_create_fkey_hook groups each foreign key with the comment pg_dump
 * writes right after it, and creates the previous one when the next begins.
 */
static bool
copydb_create_fkey_hook(void *ctx, ArchiveContentItem *item)
{
	CreateFKContext *context = (CreateFKContext *) ctx;

	if (item->desc == ARCHIVE_TAG_COMMENT && context->fkDumpId > 0 &&
		context->commentDumpId == 0)
	{
		context->commentDumpId = item->dumpId;
		return true;
	}

	if (!copydb_create_pending_fkey(context))
	{
		return false;
	}

	if (item->desc != ARCHIVE_TAG_FK_CONSTRAINT)
	{
		log_warn("Skipping dumpId %d in the foreign keys list: %s %s",
				 item->dumpId,
				 item->description,
				 item->restoreListName != NULL ? item->restoreListName : "");
		return true;
	}

	context->fkDumpId = item->dumpId;
	context->commentDumpId = 0;
	free(context->fkName);
	context->fkName = strdup(item->restoreListName != NULL ?
							 item->restoreListName : item->description);

	if (context->fkName == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	return true;
}


/*
 * copydb_create_pending_fkey creates the foreign key that the hook holds, if
 * any: pg_restore writes its SQL, with the --clean drop when asked for, and we
 * run that script in one transaction on the target.
 */
static bool
copydb_create_pending_fkey(CreateFKContext *context)
{
	if (context->fkDumpId == 0)
	{
		return true;
	}

	DumpPaths *paths = &(context->specs->dumpPaths);
	int fkDumpId = context->fkDumpId;
	char *name = context->fkName;

	context->fkDumpId = 0;

	bool exists = false;

	if (!copydb_fkey_exists(context->connection, name, &exists))
	{
		log_error("Failed to look up foreign key %s on the target", name);
		return false;
	}

	if (exists)
	{
		++context->existing;
		log_debug("Skipping foreign key %s, it exists on the target", name);
		return true;
	}

	char list[BUFSIZE] = { 0 };

	if (context->commentDumpId > 0)
	{
		sformat(list, sizeof(list), "%d;\n%d;\n", fkDumpId, context->commentDumpId);
	}
	else
	{
		sformat(list, sizeof(list), "%d;\n", fkDumpId);
	}

	if (!write_file(list, strlen(list), paths->fkOneListFilename) ||
		!pg_restore_script(&(context->specs->pgPaths),
						   paths->dumpFilename,
						   paths->fkOneListFilename,
						   paths->fkOneScriptFilename,
						   context->options))
	{
		log_error("Failed to prepare the SQL of foreign key %s", name);
		return false;
	}

	char *sql = NULL;
	long size = 0L;

	if (!read_file(paths->fkOneScriptFilename, &sql, &size))
	{
		/* errors have already been logged */
		return false;
	}

	(void) copydb_strip_client_lines(sql, PQserverVersion(context->connection));

	log_info("Creating foreign key %s", name);

	uint64_t start = time(NULL);
	FKError error = { 0 };

	if (copydb_exec_fkey_script(context->connection, sql, &error))
	{
		++context->created;
		log_info("Created foreign key %s in %" PRIu64 "s",
				 name,
				 (uint64_t) time(NULL) - start);
		return true;
	}

	if (error.connectionLost)
	{
		log_error("Failed to create foreign key %s: %s", name, error.message);
		return false;
	}

	/* without --clean, a rerun finds the foreign keys of the previous one */
	if (streq(error.sqlstate, STR_ERRCODE_DUPLICATE_OBJECT))
	{
		++context->existing;
		log_info("Skipping foreign key %s: %s", name, error.message);
		return true;
	}

	if (!streq(error.sqlstate, STR_ERRCODE_FOREIGN_KEY_VIOLATION))
	{
		log_error("Failed to create foreign key %s: [%s] %s",
				  name,
				  error.sqlstate,
				  error.message);

		if (error.detail != NULL)
		{
			log_error("DETAIL: %s", error.detail);
		}

		return false;
	}

	log_warn("Foreign key %s is violated on the target: %s%s%s",
			 name,
			 error.message,
			 error.detail != NULL ? " " : "",
			 error.detail != NULL ? error.detail : "");

	char *notValidSQL = copydb_fkey_not_valid_sql(sql);
	FKError notValidError = { 0 };
	bool notValid = false;

	if (notValidSQL == NULL)
	{
		notValidError.message = "no ADD CONSTRAINT without NOT VALID in its SQL";
	}
	else
	{
		notValid = copydb_exec_fkey_script(context->connection,
										   notValidSQL,
										   &notValidError);

		if (!notValid && notValidError.connectionLost)
		{
			log_error("Failed to create foreign key %s NOT VALID: %s",
					  name,
					  notValidError.message);
			return false;
		}
	}

	if (notValid)
	{
		++context->notValid;
		log_warn("Created foreign key %s NOT VALID in %" PRIu64 "s: "
				 "new rows are checked, the existing ones are not",
				 name,
				 (uint64_t) time(NULL) - start);
	}
	else
	{
		++context->notCreated;
		log_warn("Foreign key %s is not created: NOT VALID failed too: %s",
				 name,
				 notValidError.message);
	}

	return copydb_report_fkey_violation(paths->fkViolationsFilename,
										fkDumpId,
										name,
										&error,
										notValid,
										&notValidError);
}


/*
 * copydb_fkey_exists sets exists when the target has a foreign key that the
 * pg_restore list name "schema table constraint owner" designates.
 */
static bool
copydb_fkey_exists(PGconn *connection, const char *name, bool *exists)
{
	const char *sql =
		"select exists(select 1 "
		"  from pg_catalog.pg_constraint c "
		"  join pg_catalog.pg_class r on r.oid = c.conrelid "
		"  join pg_catalog.pg_namespace n on n.oid = r.relnamespace "
		" where c.contype = 'f' "
		"   and $1 like replace(replace(replace("
		"         n.nspname || ' ' || r.relname || ' ' || c.conname || ' ',"
		"         '\\', '\\\\'), '%', '\\%'), '_', '\\_') || '%')";
	const char *params[1] = { name };

	PGresult *result = PQexecParams(connection, sql, 1, NULL, params,
									NULL, NULL, 0);

	if (PQresultStatus(result) != PGRES_TUPLES_OK)
	{
		log_error("%s", PQerrorMessage(connection));
		PQclear(result);
		return false;
	}

	*exists = streq(PQgetvalue(result, 0, 0), "t");
	PQclear(result);

	return true;
}


/*
 * copydb_strip_client_lines blanks the lines of a pg_restore script that only
 * psql or a recent server accept: the \\restrict and \\unrestrict psql
 * meta-commands that pg_restore writes since its 2025 security releases, as we
 * run the script on a libpq connection, and SET transaction_timeout, which a
 * script of pg_restore 17 or later holds whatever the server version, and
 * which a server before Postgres 17 does not know.
 */
static void
copydb_strip_client_lines(char *sql, int serverVersion)
{
	for (char *line = sql; line != NULL && *line != '\0';)
	{
		char *next = strchr(line, '\n');

		if (strncmp(line, "\\restrict ", 10) == 0 ||
			strncmp(line, "\\unrestrict ", 12) == 0 ||
			(serverVersion < 170000 &&
			 strncmp(line, "SET transaction_timeout ", 24) == 0))
		{
			char *end = next != NULL ? next : line + strlen(line);

			memset(line, ' ', end - line);
		}

		line = next != NULL ? next + 1 : NULL;
	}
}


/*
 * copydb_exec_fkey_script runs the SQL that pg_restore wrote for one foreign
 * key. The simple query protocol runs its statements in one transaction.
 */
static bool
copydb_exec_fkey_script(PGconn *connection, const char *sql, FKError *error)
{
	PGresult *result = PQexec(connection, sql);
	ExecStatusType status = PQresultStatus(result);

	if (status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK)
	{
		PQclear(result);
		return true;
	}

	char *sqlstate = PQresultErrorField(result, PG_DIAG_SQLSTATE);
	char *message = PQresultErrorField(result, PG_DIAG_MESSAGE_PRIMARY);
	char *detail = PQresultErrorField(result, PG_DIAG_MESSAGE_DETAIL);

	strlcpy(error->sqlstate, sqlstate != NULL ? sqlstate : "", SQLSTATE_LENGTH);
	error->message = strdup(message != NULL ? message : PQerrorMessage(connection));
	error->detail = detail != NULL ? strdup(detail) : NULL;
	error->connectionLost =
		PQstatus(connection) != CONNECTION_OK ||
		strncmp(error->sqlstate, STR_ERRCODE_CLASS_CONNECTION_EXCEPTION, 2) == 0;

	PQclear(result);

	return false;
}


/*
 * copydb_fkey_not_valid_sql returns the SQL with NOT VALID at the end of its
 * ADD CONSTRAINT command, or NULL when it has none or has it already.
 */
static char *
copydb_fkey_not_valid_sql(const char *sql)
{
	const char *add = strstr(sql, "ADD CONSTRAINT ");

	if (add == NULL)
	{
		return NULL;
	}

	const char *end = strchr(add, ';');

	if (end == NULL)
	{
		return NULL;
	}

	const char *notValid = strstr(add, " NOT VALID");

	if (notValid != NULL && notValid < end)
	{
		return NULL;
	}

	PQExpBuffer buf = createPQExpBuffer();

	appendBinaryPQExpBuffer(buf, sql, end - sql);
	appendPQExpBufferStr(buf, " NOT VALID");
	appendPQExpBufferStr(buf, end);

	if (PQExpBufferBroken(buf))
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(buf);
		return NULL;
	}

	char *result = strdup(buf->data);

	destroyPQExpBuffer(buf);

	return result;
}


/*
 * copydb_report_fkey_violation appends one JSON object per line to the file,
 * so that a rerun adds to what the previous run found.
 */
static bool
copydb_report_fkey_violation(const char *filename,
							 int dumpId,
							 const char *name,
							 FKError *error,
							 bool notValid,
							 FKError *notValidError)
{
	JSON_Value *js = json_value_init_object();
	JSON_Object *jsObj = json_value_get_object(js);

	json_object_set_number(jsObj, "dumpId", dumpId);
	json_object_set_string(jsObj, "name", name);
	json_object_set_string(jsObj, "sqlstate", error->sqlstate);
	json_object_set_string(jsObj, "message", error->message);

	if (error->detail != NULL)
	{
		json_object_set_string(jsObj, "detail", error->detail);
	}

	json_object_set_string(jsObj, "action", notValid ? "not valid" : "not created");

	if (!notValid)
	{
		json_object_set_string(jsObj, "notValidError", notValidError->message);
	}

	char *line = json_serialize_to_string(js);

	FILE *out = fopen_with_umask(filename, "ab", FOPEN_FLAGS_A, 0644);

	if (out == NULL)
	{
		/* errors have already been logged */
		json_free_serialized_string(line);
		json_value_free(js);
		return false;
	}

	bool success = write_to_stream(out, line, strlen(line)) &&
				   write_to_stream(out, "\n", 1);

	success = fclose(out) == 0 && success;

	json_free_serialized_string(line);
	json_value_free(js);

	if (!success)
	{
		log_error("Failed to write file \"%s\"", filename);
	}

	return success;
}


/*
 * copydb_write_restore_list_hook is an iterator callback function.
 */
static bool
copydb_write_restore_list_hook(void *ctx, ArchiveContentItem *item)
{
	RestoreListContext *context = (RestoreListContext *) ctx;
	CopyDataSpec *specs = context->specs;

	uint32_t oid = item->objectOid;
	uint32_t catOid = item->catalogOid;
	char *name = item->restoreListName;

	bool skip = false;

	if (item->desc == ARCHIVE_TAG_ACL && item->rawRestoreListName != NULL)
	{
		ExtensionAcl *acl = NULL;
		HASH_FIND_STR(context->excludedExtensionAcls, item->rawRestoreListName, acl);
		if (acl != NULL)
		{
			skip = true;
			log_debug("Skipping ACL of excluded extension: %s", acl->name);
		}
	}

	/* pg_dump writes the COMMENT on a foreign key right after it */
	bool isFK = item->desc == ARCHIVE_TAG_FK_CONSTRAINT ||
				(context->prevIsFK && item->desc == ARCHIVE_TAG_COMMENT);

	context->prevIsFK = item->desc == ARCHIVE_TAG_FK_CONSTRAINT;

	/*
	 * Always skip DATABASE objets as pgcopydb does not create the target
	 * database.
	 */
	if (item->desc == ARCHIVE_TAG_DATABASE)
	{
		skip = true;
		log_debug("Skipping DATABASE \"%s\"", name);
	}

	if (!skip && context->fkOnly && !isFK)
	{
		skip = true;
	}

	/* the WAL worker of a referenced table truncates it alone */
	if (!skip && isFK && !context->fkOnly &&
		specs->follow && specs->walWorkers > 1)
	{
		skip = true;

		log_debug("Skipping foreign key dumpId %d until every WAL worker "
				  "reached endpos: %s %s",
				  item->dumpId,
				  item->description,
				  name);
	}

	/* one violated foreign key must not roll back the others */
	if (!skip && isFK && context->separateFK)
	{
		skip = true;

		log_debug("Skipping foreign key dumpId %d in post-data, "
				  "it is created on its own: %s %s",
				  item->dumpId,
				  item->description,
				  name);
	}

	CatalogObject key = { .catOid = catOid, .objOid = oid };

	if (!skip &&
		context->ownPublicationCount > 0 &&
		bsearch(&key, /* IGNORE-BANNED */
				context->ownPublications,
				context->ownPublicationCount,
				sizeof(CatalogObject),
				catalog_object_cmp) != NULL)
	{
		skip = true;

		log_debug("Skipping publication that pgcopydb created on the source, "
				  "dumpId %d: %s %u %s",
				  item->dumpId,
				  item->description,
				  item->objectOid,
				  name);
	}

	/*
	 * In schemas-only mode (first pass when --requirements is used), skip all
	 * non-SCHEMA archive entries so that only CREATE SCHEMA statements reach
	 * pg_restore.  This guarantees extension namespaces exist before
	 * copydb_create_pinned_extensions runs.
	 */
	if (!skip && context->schemasOnly && catOid != PG_NAMESPACE_OID)
	{
		skip = true;
	}

	/*
	 * Skip COMMENT ON EXTENSION when either of the option
	 * --skip-extensions or --skip-ext-comment has been used.
	 */
	if ((specs->skipExtensions ||
		 specs->skipCommentOnExtension) &&
		item->isCompositeTag &&
		item->tagKind == ARCHIVE_TAG_KIND_COMMENT &&
		item->tagType == ARCHIVE_TAG_TYPE_EXTENSION)
	{
		skip = true;
		log_debug("Skipping COMMENT ON EXTENSION \"%s\"", name);
	}

	/*
	 * Skip COMMENT ON EXTENSION for extensions named in [exclude-extension].
	 * Bare EXTENSION TOC entries are handled via the filter table in
	 * copydb_objectid_is_filtered_out; COMMENT ON EXTENSION has objectOid=0
	 * so it needs an explicit name-based check here.
	 */
	if (!skip &&
		item->isCompositeTag &&
		item->tagKind == ARCHIVE_TAG_KIND_COMMENT &&
		item->tagType == ARCHIVE_TAG_TYPE_EXTENSION)
	{
		SourceFilterExtensionList *excl =
			&(specs->filters.excludeExtensionList);

		for (int i = 0; i < excl->count; i++)
		{
			if (streq(name, excl->array[i].extname))
			{
				skip = true;
				log_debug("Skipping COMMENT ON EXTENSION \"%s\" "
						  "(exclude-extension)", name);
				break;
			}
		}
	}

	/*
	 * Skip COMMENT ON EXTENSION for extensions not in [include-only-extension].
	 */
	if (!skip &&
		item->isCompositeTag &&
		item->tagKind == ARCHIVE_TAG_KIND_COMMENT &&
		item->tagType == ARCHIVE_TAG_TYPE_EXTENSION)
	{
		SourceFilterExtensionList *incl =
			&(specs->filters.includeOnlyExtensionList);

		if (incl->count > 0)
		{
			bool found = false;

			for (int i = 0; i < incl->count; i++)
			{
				if (streq(name, incl->array[i].extname))
				{
					found = true;
					break;
				}
			}

			if (!found)
			{
				skip = true;
				log_debug("Skipping COMMENT ON EXTENSION \"%s\" "
						  "(not in include-only-extension)", name);
			}
		}
	}

	if (!skip && catOid == PG_NAMESPACE_OID)
	{
		if (!context->schemasOnly && specs->extRequirements != NULL)
		{
			/*
			 * When --requirements is used, schemas are restored in a
			 * dedicated first pass via copydb_write_schemas_restore_list.
			 * Always skip them in the main second pass.
			 */
			skip = true;

			log_debug("Skipping SCHEMA (restored in first pass) dumpId %d: %s",
					  item->dumpId, name);
		}
		else
		{
			bool exists = false;

			if (!copydb_schema_already_exists(specs, oid, &exists))
			{
				log_error("Failed to check if restore name \"%s\" "
						  "already exists",
						  name);
				return false;
			}

			if (exists)
			{
				skip = true;

				log_debug("Skipping already existing dumpId %d: %s %u %s",
						  item->dumpId,
						  item->description,
						  item->objectOid,
						  item->restoreListName);
			}
		}
	}

	if (!skip && copydb_objectid_has_been_processed_already(specs, item))
	{
		skip = true;

		log_debug("Skipping already processed dumpId %d: %s %u %s",
				  item->dumpId,
				  item->description,
				  item->objectOid,
				  item->restoreListName);
	}

	/*
	 * For SEQUENCE catalog entries, we want to limit the scope of the hash
	 * table search to the OID, and bypass searching by restore name. We
	 * only use the restore name for the SEQUENCE OWNED BY statements.
	 *
	 * This also allows complex filtering of sequences that are owned by
	 * table a and used as a default value in table b, where table a has
	 * been filtered-out from pgcopydb scope of operations, but not table
	 * b.
	 *
	 * The kind-based matching in filter_kind_matches_archive_desc ensures
	 * that 'default' and 'sequence owned by' filter entries do not match
	 * SEQUENCE archive items, so no name override is needed here.
	 */

	/*
	 * There could be a case where the materalized view is included in the
	 * dump, but the refresh is filtered out using [exclude-table-data].
	 * In this case, we want to skip the refresh.
	 */
	if (!skip &&
		item->desc == ARCHIVE_TAG_REFRESH_MATERIALIZED_VIEW &&
		copydb_matview_refresh_is_filtered_out(specs, oid))
	{
		skip = true;

		log_debug("Skipping materialized view refresh dumpId %d: %s %u %s",
				  item->dumpId,
				  item->description,
				  item->objectOid,
				  item->restoreListName);
	}

	if (!skip && copydb_objectid_is_filtered_out(specs, item))
	{
		skip = true;

		log_debug("Skipping filtered-out dumpId %d: %s %u %u %s",
				  item->dumpId,
				  item->description,
				  item->catalogOid,
				  item->objectOid,
				  item->restoreListName);
	}

	PQExpBuffer buf = createPQExpBuffer();

	printfPQExpBuffer(buf, "%s%d; %u %u %s %s\n",
					  skip ? ";" : "",
					  item->dumpId,
					  item->catalogOid,
					  item->objectOid,
					  item->description,
					  item->restoreListName != NULL ? item->restoreListName : "");

	/* memory allocation could have failed while building string */
	if (PQExpBufferBroken(buf))
	{
		log_error("Failed to create pg_restore list file: out of memory");
		destroyPQExpBuffer(buf);
		return false;
	}

	if (!write_to_stream(context->outStream, buf->data, buf->len))
	{
		log_error("Failed to write pg_restore list file, "
				  "see above for details");
		return false;
	}

	destroyPQExpBuffer(buf);

	return true;
}
