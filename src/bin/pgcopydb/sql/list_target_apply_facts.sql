with recursive root as (
    select c.oid, c.relkind
      from pg_catalog.pg_class c
      join pg_catalog.pg_namespace n on n.oid = c.relnamespace
     where n.nspname = $1 and c.relname = $2
), family(oid) as (
    select oid from root
     union
    select i.inhrelid from family f
      join pg_catalog.pg_inherits i on i.inhparent = f.oid
), objects as (
    select (select relkind from root) as kind,
           exists (select from family f join pg_catalog.pg_trigger t
                     on t.tgrelid = f.oid where t.tgenabled in ('R','A')) as trigger,
           exists (select from family f join pg_catalog.pg_rewrite r
                     on r.ev_class = f.oid where r.ev_type <> '1'
                    and r.ev_enabled in ('R','A')) as rule
), slots as (
    select i.indexrelid, i.indisexclusion, i.indisvalid, i.indisready, i.indimmediate,
           i.indpred is not null as partial, i.indnkeyatts, k.pos,
           f.oid as relid, i.indkey[k.pos] as attnum,
           i.indcollation[k.pos] as collation, i.indclass[k.pos] as opclass
      from family f
      join pg_catalog.pg_index i on i.indrelid = f.oid
      cross join lateral generate_series(0, i.indnkeyatts - 1) k(pos)
     where i.indisunique or i.indisexclusion
     union all
    -- The WHERE clause compares the target column even without a unique index.
    select null, false, false, false, false, false, null, a.attnum,
           r.oid, a.attnum, a.attcollation, null
      from root r join pg_catalog.pg_attribute a on a.attrelid = r.oid
     where a.attnum > 0 and not a.attisdropped
), keys as (
    select s.*, a.attname, a.atttypid, a.atttypmod, a.attnotnull,
           coalesce(cc.collisdeterministic, a.attcollation = 0)
             and coalesce(ic.collisdeterministic, s.collation = 0)
             and a.atttypid in ('pg_catalog.int2'::regtype, 'pg_catalog.int4'::regtype,
                                'pg_catalog.int8'::regtype, 'pg_catalog.uuid'::regtype,
                                'pg_catalog.bool'::regtype, 'pg_catalog.date'::regtype,
                                'pg_catalog.timestamp'::regtype, 'pg_catalog.timestamptz'::regtype,
                                'pg_catalog.text'::regtype, 'pg_catalog.varchar'::regtype)
             and (s.opclass is null or s.opclass < 16384)
             and count(*) over (partition by s.indexrelid, s.attnum) = 1 as safe
      from slots s
      left join pg_catalog.pg_attribute a on a.attrelid = s.relid and a.attnum = s.attnum
      left join pg_catalog.pg_collation cc on cc.oid = a.attcollation
      left join pg_catalog.pg_collation ic on ic.oid = s.collation
)
select o.kind, o.trigger, o.rule, k.indexrelid, k.indisexclusion, k.indisvalid,
       k.indimmediate, k.partial, k.indnkeyatts, k.attname, k.atttypid,
       k.atttypmod, k.attnotnull, k.safe, k.indisready
  from objects o left join keys k on true
 order by k.indexrelid nulls last, k.pos;
