\set ON_ERROR_STOP on
-- A secondary unique value moves between different primary keys in separate commits.
insert into d_secondary values (-1, -:seed, 1);
delete from d_secondary where id = -1;
insert into d_secondary values (-2, -:seed, 2);
delete from d_secondary where id = -2;
insert into d_secondary values (-3, -:seed, 3);
update d_excluded set v = v + 1 where id = 1;
delete from d_excluded where id = 2;
update d_scale_pair set tag = 'changed' where ctid = (select ctid from d_scale_pair order by ctid limit 1);
delete from d_scale_exact where v = 10.0;
insert into d_scale_exact values (10.00);
