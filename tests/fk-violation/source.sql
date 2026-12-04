-- Foreign keys that rows of the source violate, although the source holds
-- them as valid: session_replication_role = replica skips their triggers.
create schema fkv;

create table fkv.parent (id bigint primary key, v text);
insert into fkv.parent select g, 'p' || g from generate_series(1, 1000) g;

create table fkv.child (id bigint primary key, pid bigint, v text);
alter table fkv.child
  add constraint child_parent_fk foreign key (pid) references fkv.parent (id)
  on delete restrict;
comment on constraint child_parent_fk on fkv.child is 'a child needs a parent';
insert into fkv.child select g, g, 'c' from generate_series(1, 500) g;

create table fkv.ok (id bigint primary key, pid bigint references fkv.parent (id));
insert into fkv.ok select g, g from generate_series(1, 300) g;

-- no primary key: post-data restores a partitioned table's own primary key
-- again on a rerun, which fails with "multiple primary keys" (issue #59), and
-- the second attempt below needs post-data to reach the foreign keys.
create table fkv.pt (id bigint, pid bigint) partition by range (id);
create table fkv.pt_1 partition of fkv.pt for values from (0) to (1000000);
alter table fkv.pt
  add constraint pt_parent_fk foreign key (pid) references fkv.parent (id);
insert into fkv.pt select g, g from generate_series(1, 200) g;

create table fkv.nv (id bigint primary key, pid bigint);
insert into fkv.nv values (1, 1), (2, 777777);
alter table fkv.nv
  add constraint nv_parent_fk foreign key (pid) references fkv.parent (id)
  not valid;

-- "sp fk" is satisfied and "sp fk one" is not, so the one-at-a-time pass looks
-- "sp fk one" up while "sp fk" is already on the target.
create table fkv.sp (id bigint primary key, pid bigint, qid bigint);
alter table fkv.sp
  add constraint "sp fk" foreign key (pid) references fkv.parent (id);
alter table fkv.sp
  add constraint "sp fk one" foreign key (qid) references fkv.parent (id);
insert into fkv.sp select g, g, g from generate_series(1, 50) g;

set session_replication_role = replica;
insert into fkv.child values (100000, 999999, 'orphan');
insert into fkv.pt values (5000, 888888);
insert into fkv.sp values (100000, 1, 666666);
reset session_replication_role;
