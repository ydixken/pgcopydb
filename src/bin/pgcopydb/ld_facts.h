#ifndef LD_FACTS_H
#define LD_FACTS_H

#include "ld_pgoutput.h"
#include "ld_spool.h"
#include "catalog.h"

typedef enum
{
	FACT_KEYED, FACT_KEYLESS, FACT_SERIAL, FACT_BARRIER
} RelationClass;

typedef struct TargetApplyFacts
{
	char relkind;                  /* zero for a missing target */
	bool replicaTrigger;
	bool replicaRule;
	bool uncovered;
	bool immediateKey;
} TargetApplyFacts;

RelationClass facts_class(const TargetApplyFacts *facts, bool fullIdentity);
void facts_log(const PgoutputRelationCache *relation, const TargetApplyFacts *facts);
bool facts_check_version(PGSQL *target);
bool facts_read(PGSQL *target, PgoutputRelationCache *relation, TargetApplyFacts *facts);
bool facts_store(DatabaseCatalog *catalog, uint32_t oid, uint64_t recordOffset,
				 RelationClass class);
bool facts_compare(DatabaseCatalog *catalog, PGSQL *target,
				   const SpoolRelationCursor *relations);

#endif
