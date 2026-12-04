-- A source that no row violates: skip mode saves the validation scan of the
-- rows pgcopydb has just copied, so there is nothing here for it to hide.
create schema fks;

create table fks.parent (id bigint primary key, v text);
insert into fks.parent select g, 'p' || g from generate_series(1, 1000) g;

create table fks.child (id bigint primary key, pid bigint, v text);
alter table fks.child
  add constraint child_parent_fk foreign key (pid) references fks.parent (id)
  on delete restrict;
comment on constraint child_parent_fk on fks.child is 'a child needs a parent';
insert into fks.child select g, g, 'c' from generate_series(1, 500) g;

create table fks.ok (id bigint primary key, pid bigint references fks.parent (id));
insert into fks.ok select g, g from generate_series(1, 300) g;

-- pg_dump writes NOT VALID for the key the source holds that way, so skip mode
-- has nothing to rewrite and must not report it as one it left unvalidated.
create table fks.nv (id bigint primary key, pid bigint);
insert into fks.nv select g, g from generate_series(1, 20) g;
alter table fks.nv
  add constraint nv_parent_fk foreign key (pid) references fks.parent (id)
  not valid;

-- A constraint name carries any 63 bytes, the keywords of the rewrite
-- included, and pg_restore writes that name into a comment, a DROP and an ADD
-- alike. Both of these must be read as data, not as syntax.
create table fks.q (id bigint primary key, pid bigint, qid bigint);
alter table fks.q
  add constraint "fk NOT VALID yet" foreign key (pid) references fks.parent (id);
alter table fks.q
  add constraint "fk ADD CONSTRAINT x" foreign key (qid) references fks.parent (id);
insert into fks.q select g, g, g from generate_series(1, 10) g;

-- no primary key: post-data restores a partitioned table's own primary key
-- again on a rerun, which fails with "multiple primary keys" (issue #59).
-- Postgres before 18 refuses NOT VALID here, which is the fallback to a scan.
create table fks.pt (id bigint, pid bigint) partition by range (id);
create table fks.pt_1 partition of fks.pt for values from (0) to (1000000);
alter table fks.pt
  add constraint pt_parent_fk foreign key (pid) references fks.parent (id);
insert into fks.pt select g, g from generate_series(1, 200) g;
