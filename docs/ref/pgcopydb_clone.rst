pgcopydb clone
==============

The main pgcopydb operation is the clone operation, and for historical and
user friendliness reasons two aliases are available that implement the
same operation:

::

  pgcopydb
    clone     Clone an entire database from source to target
    fork      Clone an entire database from source to target

.. _pgcopydb_clone:

pgcopydb clone
--------------

The command ``pgcopydb clone`` copies a database from the given source
Postgres instance to the target Postgres instance.

.. include:: ../include/clone.rst

.. _pgcopydb_fork:

pgcopydb fork
-------------

The command ``pgcopydb fork`` copies a database from the given source
Postgres instance to the target Postgres instance. This command is an alias
to the command ``pgcopydb clone`` seen above.

Description
-----------

The ``pgcopydb clone`` command implements both a base copy of a source
database into a target database and also a full `Logical Decoding`__ client.
The default plugin is `pgoutput`__, built into PostgreSQL core since version 10.
The `wal2json`__ and `test_decoding`__ plugins are also supported.

__ https://www.postgresql.org/docs/current/logicaldecoding.html
__ https://www.postgresql.org/docs/current/protocol-logical-replication.html
__ https://github.com/eulerto/wal2json/
__ https://www.postgresql.org/docs/current/test-decoding.html

Base copy, or the clone operation
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The ``pgcopydb clone`` command implements the following steps:

  1. ``pgcopydb`` gets the list of ordinary and partitioned tables from a
     catalog query on the source database, and also the list of indexes, and
     the list of sequences with their current values.

     When filtering is used, the list of objects OIDs that are meant to be
     filtered out is built during this step.

  2. ``pgcopydb`` calls into ``pg_dump`` to produce the ``pre-data`` section
     and the ``post-data`` sections of the dump using Postgres custom
     format.

  3. The ``pre-data`` section of the dump is restored on the target database
     using the ``pg_restore`` command, creating all the Postgres objects
     from the source database into the target database.

     When filtering is used, the ``pg_restore --use-list`` feature is used
     to filter the list of objects to restore in this step.

     This step uses as many as ``--restore-jobs`` jobs for ``pg_restore`` to
     share the workload and restore the objects in parallel.

  4. Then as many as ``--table-jobs`` COPY sub-processes are started to
     share the workload and COPY the data from the source to the target
     database one table at a time, in a loop.

     A Postgres connection and a SQL query to the Postgres catalog table
     pg_class is used to get the list of tables with data to copy around,
     and the `reltuples` statistic is used to start with the tables with the
     greatest number of rows first, as an attempt to minimize the copy time.

  5. An auxiliary process loops through all the Large Objects found on the
     source database and copies its data parts over to the target database,
     much like pg_dump itself would.

     This step is much like ``pg_dump | pg_restore`` for large objects data
     parts, except that there isn't a good way to do just that with the
     tooling.

  6. As many as ``--index-jobs`` CREATE INDEX sub-processes are started to
     share the workload and build indexes. In order to make sure to start
     the CREATE INDEX commands only after the COPY operation has completed,
     a queue mechanism is used. As soon as a table data COPY has completed,
     all the indexes for the table are queued for processing by the CREATE
     INDEX sub-processes.
     With ``--defer-indexes`` these sub-processes start only after every table has been copied, and pgcopydb then queues the indexes of every table, largest table first.

     The primary indexes are created as UNIQUE indexes at this stage.

  7. Then the PRIMARY KEY constraints are created USING the just built
     indexes. This two-steps approach allows the primary key index itself to
     be created in parallel with other indexes on the same table, avoiding
     an EXCLUSIVE LOCK while creating the index.

  8. As many as ``--table-jobs`` VACUUM ANALYZE sub-processes are started to share the workload.
     As soon as a table data COPY has completed, the table is queued for processing by the VACUUM ANALYZE sub-processes, or, for a table with indexes, once its indexes and constraints are built.
     With ``--defer-indexes`` these sub-processes also start only after every table has been copied, and a table without an index is queued only then.

  9. An auxilliary process loops over the sequences on the source database and
     for each of them runs a separate query on the source to fetch the
     ``last_value`` and the ``is_called`` metadata the same way that pg_dump
     does.

     For each sequence, pgcopydb then calls ``pg_catalog.setval()`` on the
     target database with the information obtained on the source database.

  10. The final stage consists now of running the ``pg_restore`` command for
      the ``post-data`` section script for the whole database, and that's
      where the foreign key constraints and other elements are created.

      The *post-data* script is filtered out using the ``pg_restore
      --use-list`` option so that indexes and primary key constraints
      already created in steps 6 and 7 are properly skipped now.

      This step uses as many as ``--restore-jobs`` jobs for ``pg_restore`` to
      share the workload and restore the objects in parallel.

      Foreign keys are then created in one more ``pg_restore`` pass, with
      ``--restore-jobs`` jobs. When that pass fails, the missing foreign keys
      are created one at a time. When rows of the target violate a foreign
      key, which happens when the source holds orphan rows
      under a constraint marked valid, pgcopydb logs a warning, creates the
      foreign key ``NOT VALID`` and appends it to the
      ``schema/fkeys-violated.json`` file of the work directory, one JSON
      object per line. Where Postgres refuses ``NOT VALID``, on a partitioned
      table before Postgres 18, the foreign key is reported and left out.
      Fix the rows, then run ``ALTER TABLE ... VALIDATE CONSTRAINT`` or create
      the foreign key. See ``PGCOPYDB_FAIL_ON_FK_VIOLATION``.

      Creating a foreign key scans the whole child table to validate the rows
      that were just copied. The ``--skip-fk-validation`` option skips that
      scan for every foreign key, which trades the check on those rows for
      the time it takes. It also changes the shape of this step: the foreign
      keys are created one at a time instead of in one pass, and one that
      Postgres refuses to create ``NOT VALID`` is created with its scan
      rather than left out, so none of them makes the command exit with code
      122.

      A foreign key that is left out does not stop the run. The steps that
      follow all run, and the command then exits with code 122 and logs one
      error line per such foreign key, starting with
      ``Foreign key not created:``. The report file, and not a counter, holds
      that state, so a ``--resume`` that skips this step logs the same lines
      and exits the same way. It does not try those foreign keys again.

      The verdict comes from the target and not from the report alone: a
      foreign key of the report that the target holds by the time the command
      ends counts as present, whoever created it. So after you create one by
      hand, the next run of the same work directory exits 0 without being
      told anything. A target that cannot be reached counts as missing,
      because a check that did not run must not read as success.

.. _superuser:

Postgres privileges, superuser, and dump and restore
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Postgres has a notion of a superuser status that can be assigned to any role
in the system, and the default role *postgres* has this status. From the
`Role Attributes`__ documentation page we see that:

__ https://www.postgresql.org/docs/current/role-attributes.html

.. epigraph:: superuser status:

   *A database superuser bypasses all permission checks, except the right to
   log in. This is a dangerous privilege and should not be used carelessly;
   it is best to do most of your work as a role that is not a superuser. To
   create a new database superuser, use CREATE ROLE name SUPERUSER. You must
   do this as a role that is already a superuser.*

Some Postgres objects can only be created by superusers, and some read and
write operations are only allowed to superuser roles, such as the following
non-exclusive list:

  - Reading the `pg_authid`__ role password (even when encrypted) is
    restricted to roles with the superuser status. Reading this catalog
    table is done when calling ``pg_dumpall --roles-only`` so that the dump
    file can then be used to restore roles including their passwords.

    __ https://www.postgresql.org/docs/current/catalog-pg-authid.html

    It is possible to implement a pgcopydb migration that skips the
    passwords entirely when using the option ``--no-role-passwords``. In
    that case though authentication might fail until passwords have been
    setup again correctly.

  - Most of the available Postgres extensions, at least when being written
    in C, are then only allowed to be created by roles with superuser
    status.

    When such an extension contains `Extension Configuration Tables`__ and
    has been created with a role having superuser status, then the same
    superuser status is needed again to pg_dump and pg_restore that
    extension and its current configuration.

    __ https://www.postgresql.org/docs/current/extend-extensions.html#EXTEND-EXTENSIONS-CONFIG-TABLES

  - Reading every row of a table whose `row security policies`__ apply to
    the connecting role. Like ``pg_dump``, pgcopydb sets ``row_security``
    to ``off``, so such a table makes the data copy and ``pgcopydb compare
    data`` fail with *query would be affected by row-level security policy*
    instead of silently skipping the rows the policy hides.

    __ https://www.postgresql.org/docs/current/ddl-rowsecurity.html

    Use a superuser, a role with ``BYPASSRLS``, or the table owner when the
    table does not use ``FORCE ROW LEVEL SECURITY``.

When using pgcopydb it is possible to split your migration in privileged and
non-privileged parts, like in the following examples:

.. code-block:: bash
  :linenos:

   $ coproc ( pgcopydb snapshot )

   # first two commands would use a superuser role to connect
   $ pgcopydb copy roles --source ... --target ...
   $ pgcopydb copy extensions --source ... --target ...

   # now it's possible to use a non-superuser role to connect
   $ pgcopydb clone --skip-extensions --source ... --target ...

   $ kill -TERM ${COPROC_PID}
   $ wait ${COPROC_PID}

In such a script, the calls to :ref:`pgcopydb_copy_roles` and
:ref:`pgcopydb_copy_extensions` would be done with connection strings that
connects with a role having superuser status; and then the call to *pgcopydb
clone* would be done with a non-privileged role, typically the role that
owns the source and target databases.

.. warning::

   That said, there is currently a limitation in ``pg_dump`` that impacts
   pgcopydb. When an extension with configuration table has been installed
   as superuser, even the main ``pgcopydb clone`` operation has to be done
   with superuser status.

   That's because pg_dump filtering (here, there ``--exclude-table`` option)
   does not apply to extension members, and pg_dump does not provide a
   mechanism to exclude extensions.

.. _extension_aware_migration:

Extension-aware migration
^^^^^^^^^^^^^^^^^^^^^^^^^

pgcopydb detects certain extensions in the source catalog and automatically
runs extension-specific steps at the right point in the pipeline. No
configuration is required: the behaviour is triggered by the presence of the
extension in the source database. If an extension is listed under
``[exclude-extension]`` in the :ref:`config` filter file it is
never fetched into the catalog, so its hook is skipped.

TimescaleDB
~~~~~~~~~~~

When ``timescaledb`` is detected in the source database, pgcopydb calls two
functions on the *target* database:

- **Before** ``pg_restore --pre-data``: ``timescaledb_pre_restore()`` puts
  TimescaleDB into restore mode so it does not interfere with schema
  restore.

- **After** ``pg_restore --post-data``: ``timescaledb_post_restore()``
  re-enables normal TimescaleDB operation.

Both the source and the target databases must have the TimescaleDB extension
installed.

Citus
~~~~~

When ``citus`` is detected in the source database, pgcopydb queries the
``citus_tables`` view on the source coordinator and, **after**
``pg_restore --pre-data`` (at which point tables exist on the target as
empty plain PostgreSQL tables), calls ``create_distributed_table()`` and
``create_reference_table()`` on the *target* coordinator.

Co-location groups are preserved: within each group the alphabetically
first table is created with ``shard_count := N, colocate_with := 'none'``
and the remaining tables reference it via ``colocate_with``. Reference
tables are always created after all distributed tables.

Data is then copied through the Citus coordinator, which routes rows to the
correct shards transparently — shard tables are never visible to pgcopydb.
Both the source and the target must be Citus coordinators (multi-worker
clusters are fully supported).

.. _all_databases:

Cloning all databases with ``--all-databases``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When using the ``--all-databases`` option, ``pgcopydb clone`` enumerates
all non-template user databases on the source Postgres instance and clones
each of them to the target instance in a single invocation.

The source and target URIs must point to the instance level (e.g.
``postgres://host/postgres``) rather than to a specific application
database. ``pgcopydb`` derives per-database connection strings by
substituting the database name component.

The operation is structured in three sequential phases:

  1. **Phase I — snapshot export and pre-data**: Roles are copied once at
     the instance level. A snapshot holder subprocess exports one consistent
     ``REPEATABLE READ`` snapshot per source database and holds those
     transactions open. A pool of ``--table-jobs`` pre-data workers then
     processes the databases in parallel, running schema fetch,
     ``pg_dump --pre-data``, and ``pg_restore --pre-data`` for each.

  2. **Phase II — global COPY, indexes, and VACUUM**: All tables across all
     databases are sorted by size (largest first) and processed by a single
     shared pool of workers — ``--table-jobs`` COPY workers,
     ``--index-jobs`` index/constraint workers, and ``--table-jobs`` VACUUM
     workers. The pools are not allocated per-database; they serve the
     entire workload globally.
     With ``--defer-indexes`` the index and VACUUM workers start only after the last COPY of Phase II is done, and Phase III starts once they have finished.

  3. **Phase III — post-data**: Databases are finalized one at a time:
     large objects (with ``--large-objects-jobs`` workers) and the user rows
     of extension configuration tables are copied, then
     ``pg_restore --post-data`` applies remaining objects (triggers, rules,
     comments, etc.) and sequences are reset to match the source.

The ``postgres`` database is cloned like any other, so the user rows of its
extension configuration tables are copied too, as a single-database clone of
``postgres`` does: with pg_cron, that is the jobs in ``cron.job`` and their
run history in ``cron.job_run_details``.

A **consolidated summary** is printed at the end aggregating timings
across all databases.

For details about the process tree and the cross-database COPY queue,
see :ref:`all_databases_concurrency`.

.. _change_data_capture:

Change Data Capture using Postgres Logical Decoding
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When using the ``--follow`` option the steps from the :ref:`pgcopydb_follow`
command are also run concurrently to the main copy. The Change Data Capture
is then automatically driven from a prefetch-only phase to the
prefetch-and-catchup phase, which is enabled as soon as the base copy is
done.

See the command :ref:`pgcopydb_stream_sentinel_set_endpos` to remote control
the follow parts of the command even while the command is already running.

The command :ref:`pgcopydb_stream_cleanup` must be used to free resources
created to support the change data capture process.

.. important::

   Make sure to read the documentation for :ref:`pgcopydb_follow` and the
   specifics about `Logical Replication Restrictions`__ as documented by
   Postgres.

   __ https://www.postgresql.org/docs/current/logical-replication-restrictions.html


.. _change_data_capture_example_1:

Change Data Capture Example 1
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A simple approach to applying changes after the initial base copy has been
done follows:

.. code-block:: bash
  :linenos:

   $ pgcopydb clone --follow &

   # later when the application is ready to make the switch
   $ pgcopydb stream sentinel set endpos --current

   # later when the migration is finished, clean-up both source and target
   $ pgcopydb stream cleanup

.. _change_data_capture_example_2:

Change Data Capture Example 2
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

In some cases, it might be necessary to have more control over some of the
steps taken here. Given pgcopydb flexibility, it's possible to implement the
following steps:

  1. Grab a snapshot from the source database and hold an open Postgres
     connection for the duration of the base copy.

     In case of crash or other problems with the main operations, it's then
     possible to resume processing of the base copy and the applying of the
     changes with the same snapshot again.

     This step is also implemented when using ``pgcopydb clone --follow``.
     That said, if the command was interrupted (or crashed), then the
     snapshot would be lost.

  2. Setup the logical decoding within the snapshot obtained in the previous
     step, and the replication tracking on the target database.

     The following SQL objects are then created:

       - a replication slot on the source database,
       - a replication origin on the target database.

     This step is also implemented when using ``pgcopydb clone --follow``.
     There is no way to implement Change Data Capture with pgcopydb and skip
     creating those SQL objects.

  3. Start the base copy of the source database, and prefetch logical
     decoding changes to ensure that we consume from the replication slot
     and allow the source database server to recycle its WAL files.

  4. Remote control the apply process to stop consuming changes and applying
     them on the target database.

  5. Re-sync the sequences to their now-current values.

     Sequences are not handled by Postgres logical decoding, so extra care
     needs to be implemented manually here.

     .. important::

        The next version of pgcopydb will include that step in the
        ``pgcopydb clone --snapshot`` command automatically, after it stops
        consuming changes and before the process terminates.

  6. Clean-up the specific resources created for supporting resumability of
     the whole process (replication slot on the source database, replication
     origin on the target database).

  7. Stop holding a snaphot on the source database by stopping the
     ``pgcopydb snapshot`` process left running in the background.

If the command ``pgcopydb clone --follow`` fails it's then possible to start
it again. It will automatically discover what was done successfully and what
needs to be done again because it failed or was interrupted (table copy,
index creation, resuming replication slot consuming, resuming applying
changes at the right LSN position, etc).

A run that re-uses the replication slot of an interrupted run cannot import
that slot's snapshot anymore. When table data is still left to copy,
``pgcopydb clone --follow --resume --not-consistent`` exits before it copies
any table, see ``--resume`` below.

Here is an example implement the previous steps:

.. code-block:: bash
  :linenos:

   $ pgcopydb snapshot &

   $ pgcopydb stream setup

   $ pgcopydb clone --follow &

   # later when the application is ready to make the switch
   $ pgcopydb stream sentinel set endpos --current

   # when the follow process has terminated, re-sync the sequences
   $ pgcopydb copy sequences

   # later when the migration is finished, clean-up both source and target
   $ pgcopydb stream cleanup

   # now stop holding the snapshot transaction (adjust PID to your environment)
   $ kill %1


Options
-------

The following options are available to ``pgcopydb clone``:

--source

  Connection string to the source Postgres instance. See the Postgres
  documentation for `connection strings`__ for the details. In short both
  the quoted form ``"host=... dbname=..."`` and the URI form
  ``postgres://user@host:5432/dbname`` are supported.

  __ https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING

--target

  Connection string to the target Postgres instance.

  pgcopydb sets ``tcp_keepalives_idle`` and ``tcp_keepalives_interval`` to 10 seconds and ``tcp_keepalives_count`` to 6 on its target sessions, over any server, role or connection string value.
  The ``pg_dump`` and ``pg_restore`` sessions, and the session in which ``pgcopydb compare`` reads the target's catalogs, do not get these settings.
  When a session waits on its client, for example in ``COPY FROM STDIN`` or idle in a transaction, and the client stays unreachable for about 70 seconds, the target ends the session and releases its locks.
  That covers a pgcopydb process that died without its connection close reaching the target, which the target would otherwise notice only after about two hours at the kernel defaults.
  It also ends a live session whose client is unreachable for that long, such as across a network partition.
  A session busy in a long statement, such as ``CREATE INDEX``, keeps its locks until that statement ends.
  Behind a connection pooler, these settings apply only to the connection between the pooler and the target.

--dir

  During its normal operations pgcopydb creates a lot of temporary files to
  track sub-processes progress. Temporary files are created in the directory
  specified by this option, or defaults to
  ``${TMPDIR}/pgcopydb`` when the environment variable is set, or
  otherwise to ``/tmp/pgcopydb``.

--table-jobs

  How many tables can be processed in parallel.

  This limit applies to the COPY and VACUUM ANALYZE operations, more sub-processes will be running at the same time that this limit while the CREATE INDEX operations are in progress, though then the processes are only waiting for the target Postgres instance to do all the work.

--index-jobs

  How many indexes can be built in parallel, globally.
  A good option is to set this option to the count of CPU cores that are available on the Postgres target system, minus some cores that are going to be used for handling the COPY operations, unless ``--defer-indexes`` is used.

--restore-jobs

  How many threads or processes can be used during pg_restore. A good option is
  to set this option to the count of CPU cores that are available on the
  Postgres target system.

  If this value is not set, we reuse the ``--index-jobs`` value. If that value
  is not set either, we use the the default value for ``--index-jobs``.

--large-object-jobs

  How many worker processes to start to copy Large Objects concurrently.

--split-tables-larger-than

   Allow :ref:`same_table_concurrency` when processing the source database.
   This environment variable value is expected to be a byte size, and bytes
   units B, kB, MB, GB, TB, PB, and EB are known.

--estimate-table-sizes

   Use estimates on table sizes to decide how to split tables when using
   :ref:`same_table_concurrency`.

   When this option is used, we run ``vacuumdb --analyze-only --jobs=<table-jobs>``
   command on the source database that updates the statistics for the number of
   pages for each relation. Later, we use the number of pages, and the size for
   each page to estimate the actual size of the tables.

   If you wish to run the ANALYZE command manually before running pgcopydb, you
   can use the ``--skip-analyze`` option. This way, you can decrease the time
   spent on the migration.

--drop-if-exists

  When restoring the schema on the target Postgres instance, ``pgcopydb``
  actually uses ``pg_restore``. When this options is specified, then the
  following pg_restore options are also used: ``--clean --if-exists``.

  This option is useful when the same command is run several times in a row,
  either to fix a previous mistake or for instance when used in a continuous
  integration system.

  This option causes ``DROP TABLE`` and ``DROP INDEX`` and other DROP
  commands to be used. Make sure you understand what you're doing here!

--roles

  The option ``--roles`` add a preliminary step that copies the roles found
  on the source instance to the target instance. As Postgres roles are
  global object, they do not exist only within the context of a specific
  database, so all the roles are copied over when using this option.

  The ``pg_dumpall --roles-only`` is used to fetch the list of roles from
  the source database, and this command includes support for passwords. As a
  result, this operation requires the superuser privileges.

  See also :ref:`pgcopydb_copy_roles`.

--no-role-passwords

  Do not dump passwords for roles. When restored, roles will have a null
  password, and password authentication will always fail until the password
  is set. Since password values aren't needed when this option is specified,
  the role information is read from the catalog view pg_roles instead of
  pg_authid. Therefore, this option also helps if access to pg_authid is
  restricted by some security policy.

--no-owner

  Do not output commands to set ownership of objects to match the original
  database. By default, ``pg_restore`` issues ``ALTER OWNER`` or ``SET
  SESSION AUTHORIZATION`` statements to set ownership of created schema
  elements. These statements will fail unless the initial connection to the
  database is made by a superuser (or the same user that owns all of the
  objects in the script). With ``--no-owner``, any user name can be used for
  the initial connection, and this user will own all the created objects.

--skip-large-objects

  Skip copying large objects, also known as blobs, when copying the data
  from the source database to the target database.

--skip-extensions

  Skip copying extensions from the source database to the target database.

  When used, schema that extensions depend-on are also skipped: it is
  expected that creating needed extensions on the target system is then the
  responsibility of another command (such as
  :ref:`pgcopydb_copy_extensions`), and schemas that extensions depend-on
  are part of that responsibility.

  Because creating extensions require superuser, this allows a multi-steps
  approach where extensions are dealt with superuser privileges, and then
  the rest of the pgcopydb operations are done without superuser privileges.

--skip-ext-comments

  Skip copying COMMENT ON EXTENSION commands. This is implicit when using
  --skip-extensions.

--requirements <filename>

  This option allows to specify which version of an extension to install on
  the target database. The given filename is expected to be a JSON file, and
  the JSON contents must be an array of objects with the keys ``"name"`` and
  ``"version"``.

  The command ``pgcopydb list extensions --requirements --json`` produces
  such a JSON file and can be used on the target database instance to get
  started.

  See also the command ``pgcopydb list extensions --available-versions``.

  See also :ref:`pgcopydb_list_extensions`.

--skip-collations

  Skip copying collations from the source database to the target database.

  In some scenarios the list of collations provided by the Operating System
  on the source and target system might be different, and a mapping then
  needs to be manually installed before calling pgcopydb.

  Then this option allows pgcopydb to skip over collations and assume all
  the needed collations have been deployed on the target database already.

  See also :ref:`pgcopydb_list_collations`.

--skip-vacuum

  Skip running VACUUM ANALYZE on the target database once a table has been
  copied, its indexes have been created, and constraints installed.

--skip-analyze

  Skip running ``vacuumdb --analyze-only`` on the source database to update
  statistics that are required when estimating table sizes.

  This option is useful only when using ``--estimate-table-sizes`` and the user
  runs the relevant ANALYZE command manually before running pgcopydb.

--skip-db-properties

  Skip fetching database properties and copying them using the SQL command
  ``ALTER DATABASE ... SET name = value``. This is useful when the source
  and target database have a different set of properties, or when the target
  database is hosted in a way that disabled setting some of the properties
  that have been set on the source database, or also when copying these
  settings is not wanted.

--skip-split-by-ctid

  Skip splitting tables based on CTID during the copy operation. By default,
  pgcopydb splits large tables into smaller chunks based on the CTID column
  if there isn't a unique integer column in the table. However, in some cases
  you may want to skip this splitting process if the CTID range scan is slow
  in the underlying system.

--skip-fk-validation

  Create every foreign key ``NOT VALID``, which skips the scan that validates
  the rows already on the target. Each one of those scans reads a whole table,
  so on a large migration this is the difference between minutes and hours.

  The end state is this: the foreign key is on the target and Postgres enforces
  it on every write that follows, and the rows that pgcopydb copied are never
  checked against it. Run ``ALTER TABLE ... VALIDATE CONSTRAINT`` when you want
  that check, at a time of your choosing. The foreign keys to validate are
  listed in ``schema/fkeys-unvalidated.json`` of the work directory, one JSON
  object per line, and the run logs one summary line that names the file.

  ``pgcopydb compare schema`` does not look at foreign keys at all, so it will
  not tell you that the target holds one that is not validated.

  A later run of the same work directory without this option leaves those
  foreign keys alone as long as its pass creates them without ``--clean``: it
  reads ``schema/fkeys-unvalidated.json`` and keeps a foreign key that the
  report names where it is, rather than calling intact rows a violation.
  ``ALTER TABLE ... VALIDATE CONSTRAINT`` is then the way to validate them.
  That provenance lives in the work directory, so a run that starts from an
  empty one treats a ``NOT VALID`` foreign key it finds on the target as one it
  did not make.

  A pass that restores with ``--clean --if-exists`` is the exception. It drops
  each foreign key and creates it as the dump has it, which validates it and
  pays for the scan. The foreign key pass of the WAL workers does exactly that
  when ``schema/fkeys.done`` is gone, so that it can repair a pass which
  stopped halfway.

  A resumed run carries this option only when you pass it again, as with every
  other option: pgcopydb reads them from the command line and not from the work
  directory. On the repair path above that is the difference between foreign
  keys that stay ``NOT VALID`` and foreign keys that are validated again.

  A foreign key that the source holds ``NOT ENFORCED`` is rewritten as well:
  PostgreSQL 18 accepts ``NOT ENFORCED NOT VALID``.

  Where Postgres refuses ``NOT VALID``, on a partitioned table before Postgres
  18, the foreign key is created with its scan, which is slow but complete, and
  reported with that reason. The run does not fail for it. Should that scan then
  find a row that violates the foreign key, the key is a violation like any
  other: it goes to ``schema/fkeys-violated.json`` and the rules of
  ``PGCOPYDB_FAIL_ON_FK_VIOLATION`` apply.

  Everywhere else this option hides a violation rather than reporting one. The
  rows of the target are never read, so a foreign key that they violate is
  created ``NOT VALID``, the run exits 0, and nothing names it. That is the
  trade this option asks for, and it is why pgcopydb refuses to run with both
  this option and ``PGCOPYDB_FAIL_ON_FK_VIOLATION=true``: the first declines
  the check that the second one acts on, and serving one of them quietly would
  leave you with a gate that cannot fire.

  The command ``pgcopydb copy db`` takes this option too.

--defer-indexes

  Build indexes and constraints, and run VACUUM ANALYZE, only once the data of every table has been copied, as steps 6 and 8 above describe.
  Without this option the indexes of a table are built while other tables are still being copied; with it no index build overlaps a COPY, and without ``--all-databases`` the deferred phase also waits for the extension data, large-object and sequence steps to finish, so the run can take longer.
  The commands ``pgcopydb copy db`` and ``pgcopydb copy data`` take this option too.

--filters <filename>

  This option allows to exclude table and indexes from the copy operations.
  See :ref:`filtering` for details about the expected file format and the
  filtering options available.

--fail-fast

  Abort early in case of error by sending the TERM signal to all the
  processes in the pgcopydb process group.

--restart

  When running the pgcopydb command again, if the work directory already
  contains information from a previous run, then the command refuses to
  proceed and delete information that might be used for diagnostics and
  forensics.

  In that case, the ``--restart`` option can be used to allow pgcopydb to
  delete traces from a previous run.

--resume

  When the pgcopydb command was terminated before completion, either by an
  interrupt signal (such as C-c or SIGTERM) or because it crashed, it is
  possible to resume the database migration.

  When resuming activity from a previous run, table data that was fully
  copied over to the target server is not sent again. Table data that was
  interrupted during the COPY has to be started from scratch even when using
  ``--resume``: the COPY command in Postgres is transactional and was rolled
  back.

  A table split for :ref:`same_table_concurrency` is kept as is when all its parts were copied.
  A table with only some of its parts copied is truncated and all its parts are copied again, because a part can commit its COPY before pgcopydb records it as done.

  Same reasonning applies to the CREATE INDEX commands and ALTER TABLE
  commands that pgcopydb issues, those commands are skipped on a
  ``--resume`` run only if known to have run through to completion on the
  previous one.
  The same holds for the VACUUM ANALYZE of each table.
  An ALTER TABLE that adds a constraint is also skipped when the target table already has a constraint of that name whose ``pg_get_constraintdef()`` text equals the source's.
  A run that stops before recording that ALTER TABLE as done leaves such a constraint once the ALTER TABLE commits, which can happen after the run has died.
  When the two texts differ, the run stops with an error that shows both.
  ``search_path`` and the server version change that text, so one constraint can print differently on the source and the target.
  A resume skips the large-object step only when the previous run finished it, and the configuration rows of an extension only when the previous run finished copying them.
  A large object that a resume copies again is cut to its length on the source.
  With ``--defer-indexes``, a resume after a run that copied every table starts no COPY supervisor or COPY worker.
  When that run also built every index and constraint, the resume's deferred phase builds no index and runs only the VACUUM ANALYZE of the tables not yet vacuumed.
  With ``--all-databases`` such a resume runs the COPY step again, as it does without ``--defer-indexes``.

  Finally, ``--resume`` requires either ``--not-consistent`` or a snapshot that is still live, given with ``--snapshot`` or found in the work directory.

  With ``--follow``, a retry that creates a new replication slot can initialize a missing sentinel at that slot's start LSN.
  This covers failures before initial slot creation, without discarding the work directory.
  Existing sentinel positions, endpos, and apply mode are preserved during setup.
  A retry that reuses a retained slot requires a valid sentinel in its source catalog; missing or unreadable recovery state causes an error rather than reinitialization.

  With ``--follow``, a retry that creates a new replication slot copies table data under that slot's snapshot, even with ``--not-consistent``.
  A retry that reuses a retained slot cannot import its snapshot once the process that created the slot has ended, and apply replays every change since the slot LSN.
  When table data is still left to copy, such a retry with ``--not-consistent`` exits with code 3 before it copies anything, and its error starts with ``Refusing to resume the copy:``.
  To recover, run ``pgcopydb stream cleanup`` with the same ``--dir``, ``--slot-name`` and ``--origin`` as the failed run, then start over with ``--restart``, adding ``--drop-if-exists`` when the target already has the schema.
  Resuming without ``--not-consistent`` works only while a ``pgcopydb snapshot --follow`` process still holds the snapshot.

--not-consistent

  In order to be consistent, pgcopydb exports a Postgres snapshot by calling
  the `pg_export_snapshot()`__ function on the source database server. The
  snapshot is then re-used in all the connections to the source database
  server by using the ``SET TRANSACTION SNAPSHOT`` command.

  Per the Postgres documentation about ``pg_export_snapshot``:

    Saves the transaction's current snapshot and returns a text string
    identifying the snapshot. This string must be passed (outside the
    database) to clients that want to import the snapshot. The snapshot is
    available for import only until the end of the transaction that exported
    it.

  __ https://www.postgresql.org/docs/current/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION-TABLE

  Now, when the pgcopydb process was interrupted (or crashed) on a previous
  run, it is possible to resume operations, but the snapshot that was
  exported does not exists anymore. The pgcopydb command can only resume
  operations with a new snapshot, and thus can not ensure consistency of the
  whole data set, because each run is now using their own snapshot.

  With ``--follow``, a replication slot that the same command creates comes with a live snapshot, and the copy uses it even with ``--not-consistent``, because apply replays every change from that slot's LSN.
  With a slot that the command re-uses, left by an interrupted run or held by ``pgcopydb snapshot --follow``, ``--not-consistent`` imports no snapshot.
  While table data is left to copy, the command then exits with code 3 before it copies any table, and its error starts with ``Refusing to resume the copy:``.

--snapshot

  Instead of exporting its own snapshot by calling the PostgreSQL function
  ``pg_export_snapshot()`` it is possible for pgcopydb to re-use an already
  exported snapshot.

--follow

  When the ``--follow`` option is used then pgcopydb implements Change Data
  Capture as detailed in the manual page for :ref:`pgcopydb_follow` in
  parallel to the main copy database steps.

  The replication slot is created using the same snapshot as the main
  database copy operation, and the changes to the source database are
  prefetched only during the initial copy, then prefetched and applied in a
  catchup process.

  It is possible to give ``pgcopydb clone --follow`` a termination point
  (the LSN endpos) while the command is running with the command
  :ref:`pgcopydb_stream_sentinel_set_endpos`.

--plugin

  Logical decoding output plugin to use. The default is `pgoutput`__ which
  is built into PostgreSQL core (since Postgres 10) and does not require
  any extension installation on the source server. Using pgoutput avoids
  the need for superuser to install an extension and works with any
  PostgreSQL publication-based setup.

  With ``--follow`` and pgoutput, pgcopydb creates its publication on the source before it exports the snapshot, unless ``--publication`` names one, and with ``--wal-workers`` above 1 it creates the publications ``<slot>_t<oid>``.
  The post-data step of ``pgcopydb clone --follow`` does not restore these publications on the target, and it restores every other publication of the source.
  A ``pgcopydb clone`` without ``--follow``, for example after ``pgcopydb snapshot --follow``, restores them as well.

  It is also possible to use `test_decoding`__ or `wal2json`__. Both are
  still supported for backwards compatibility.

  __ https://www.postgresql.org/docs/current/protocol-logical-replication.html
  __ https://www.postgresql.org/docs/current/test-decoding.html
  __ https://github.com/eulerto/wal2json/

--wal2json-numeric-as-string

  When using the wal2json output plugin, it is possible to use the
  ``--wal2json-numeric-as-string`` option to instruct wal2json to output
  numeric values as strings and thus prevent some precision loss.

  You need to have a wal2json plugin version on source database that supports
  ``--numeric-data-types-as-string`` option to use this option.

  See also the documentation for `wal2json`__ regarding this option for details.

  __ https://github.com/eulerto/wal2json/pull/255

--slot-name

  Logical decoding slot name to use. Defaults to ``pgcopydb``. which is
  unfortunate when your use-case involves migrating more than one database
  from the source server.

--create-slot

  Instruct pgcopydb to create the logical replication slot to use.

--endpos

  Logical replication target LSN to use. Automatically stop replication and
  exit with normal exit status 0 when receiving reaches the specified LSN.
  If there's a record with LSN exactly equal to lsn, the record will be
  output.

  The ``--endpos`` option is not aware of transaction boundaries and may
  truncate output partway through a transaction. Any partially output
  transaction will not be consumed and will be replayed again when the slot
  is next read from. Individual messages are never truncated.

  See also documentation for `pg_recvlogical`__.

  __ https://www.postgresql.org/docs/current/app-pgrecvlogical.html

--use-copy-binary

  Use the COPY WITH (FORMAT BINARY) instead of the COPY command. 

  See also documentation for `COPY`__.

  __ https://www.postgresql.org/docs/current/sql-copy.html

--origin

  Logical replication target system needs to track the transactions that
  have been applied already, so that in case we get disconnected or need to
  resume operations we can skip already replayed transaction.

  Postgres uses a notion of an origin node name as documented in
  `Replication Progress Tracking`__. This option allows to pick your own
  node name and defaults to "pgcopydb". Picking a different name is useful
  in some advanced scenarios like migrating several sources in the same
  target, where each source should have their own unique origin node name.

  __ https://www.postgresql.org/docs/current/replication-origins.html

--wal-workers

  Number of processes that receive and apply changes, from 1 to 16.
  The default is 1, which keeps the replication slot, origin and publication names of a single process.
  With a value above 1, the follow process supervises N WAL workers, and each of them runs its own receive and apply processes for the tables assigned to it.
  Worker k, from 1 to N-1, uses the slot ``<slot>_w<k>`` and the origin ``<origin>_w<k>`` while worker 0 keeps the given names, and each published table gets its own publication ``<slot>_t<oid>`` instead of one publication for all tables.
  Each worker keeps its catalog and its CDC files in the ``w<k>`` sub-directory of the CDC directory.

  The sentinel of the work directory stays the place to control and watch the run.
  The supervisor copies its endpos and apply settings to every worker, and ``pgcopydb stream sentinel get`` reports the lowest write, flush and replay LSN of all workers.
  The replay LSN reaches endpos there only once the command is done, see :ref:`wal_workers_endpos` for the one case where it stays below.
  The command finishes when every worker has reached endpos.
  Every worker stops before the first transaction that commits past endpos, so a transaction that changes the tables of several workers is applied by all of them or by none.
  A worker that reached endpos moves its replication slot and origin to endpos, so after a clean finish every origin equals endpos, also for a worker whose tables saw no change.
  A resume that finds the origin of a worker already at endpos applies nothing and still moves the slot of that worker to endpos once its receive got there, which is safe because an origin gets to endpos only through an applied commit or through that same move.
  When endpos falls inside the COMMIT record of a transaction, the slot and origin of a worker that gets that transaction stay where that record starts, so the transaction still arrives when endpos is raised.
  When endpos moves after a worker finished, that worker starts again, and the command fails when endpos is set below what a worker already applied.
  A worker also fails when it receives changes of a table assigned to another worker, and the command fails when a publication of a worker is missing or publishes a table of another worker, see :ref:`wal_workers_endpos`.
  A table assigned to no worker, such as a partition created during the run, goes to the worker of its partitioned table, and as with one worker it must exist on the target.
  When a worker fails, or a signal asks the supervisor to stop, the supervisor stops the other workers and the command exits with an error.
  A worker also stops when its supervisor exits, and on Linux its receive and apply processes stop when it exits.
  ``pgcopydb stream cleanup`` drops the slots, publications and origins of every worker.

  The foreign keys stay off the target until every worker reached endpos, because the worker of a referenced table applies a TRUNCATE of that table without the tables of the other workers.
  The post-data step leaves the foreign keys and their comments out, and once every worker reached endpos a second ``pg_restore`` pass creates them, and keeps ``NOT VALID`` and ``NOT ENFORCED`` as on the source.
  It validates every foreign key that the rows of the target satisfy, and creates one they violate ``NOT VALID`` instead, as in step 10 above.
  ``--skip-fk-validation`` changes that pass: it creates every foreign key ``NOT VALID``, whatever the rows of the target hold, and validates none.
  Exit 0 means that the foreign keys exist, and a command that stops before that, on a signal or an error, exits with an error and logs ``Foreign keys are pending``.
  A foreign key that Postgres refuses to create ``NOT VALID`` is left out, and the command exits with code 122 after the steps that follow have run, unless ``--skip-fk-validation`` is in effect: that option has such a foreign key created with its scan instead.
  See :ref:`resuming_operations` for a rerun.

  A value above 1 requires a source running Postgres 13 or later, the pgoutput plugin, a publication that pgcopydb manages (no ``--publication``), no ``--all-databases``, ``--follow``, a slot name of at most 51 bytes and an origin of at most 59 bytes.
  The slot name and the origin must not end in ``_w<digits>`` or ``_t<digits>``, because WAL workers name their own slots, origins and publications that way.

--follow-mode

  Pipeline that the follow processes use, ``sqlite`` (the default) or ``performance``.
  ``sqlite`` is the SQLite CDC store, at every worker count.
  ``performance`` writes the raw spool of :ref:`raw_spool` instead, and it requires ``--plugin pgoutput``, refuses ``--wal-high-traffic-tables``, and for now requires ``--wal-workers 1``.
  The mode belongs to the work directory: a run whose mode differs from the recorded one is refused with ``Refusing the work directory:`` before it writes.
  A directory written by a pgcopydb that had no follow mode is a ``sqlite`` directory.

--wal-high-traffic-tables

  Comma-separated list of ``schema.table`` entries, without spaces, that each get a WAL worker of their own.
  The list requires ``--wal-workers`` above 1, holds at most as many entries as WAL workers, and names each table once.

--verbose, --notice

  Increase current verbosity. The default level of verbosity is INFO. In
  ascending order pgcopydb knows about the following verbosity levels:
  FATAL, ERROR, WARN, INFO, NOTICE, SQL, DEBUG, TRACE.

--debug

  Set current verbosity to DEBUG level.

--trace

  Set current verbosity to TRACE level.

--quiet

  Set current verbosity to ERROR level.

Environment
-----------

PGCOPYDB_SOURCE_PGURI

  Connection string to the source Postgres instance. When ``--source`` is
  ommitted from the command line, then this environment variable is used.

PGCOPYDB_TARGET_PGURI

  Connection string to the target Postgres instance. When ``--target`` is
  ommitted from the command line, then this environment variable is used.

PGCOPYDB_TABLE_JOBS

   Number of concurrent jobs allowed to run COPY operations in parallel.
   When ``--table-jobs`` is ommitted from the command line, then this
   environment variable is used.

PGCOPYDB_INDEX_JOBS

   Number of concurrent jobs allowed to run CREATE INDEX operations in
   parallel. When ``--index-jobs`` is ommitted from the command line, then
   this environment variable is used.

PGCOPYDB_RESTORE_JOBS

   Number of concurrent jobs allowed to run `pg_restore` operations in
   parallel. When ``--restore-jobs`` is ommitted from the command line, then
   this environment variable is used.

PGCOPYDB_LARGE_OBJECTS_JOBS

   Number of concurrent jobs allowed to copy Large Objects data in parallel.
   When ``--large-objects-jobs`` is ommitted from the command line, then
   this environment variable is used.

PGCOPYDB_SPLIT_TABLES_LARGER_THAN

   Allow :ref:`same_table_concurrency` when processing the source database.
   This environment variable value is expected to be a byte size, and bytes
   units B, kB, MB, GB, TB, PB, and EB are known.

   When ``--split-tables-larger-than`` is ommitted from the command line,
   then this environment variable is used.

PGCOPYDB_SPLIT_MAX_PARTS

   Limit the maximum number of parts when :ref:`same_table_concurrency` is
   used. When ``--split-max-parts`` is ommitted from the command line, then this
   environment variable is used.

PGCOPYDB_ESTIMATE_TABLE_SIZES

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb estimates the size of tables to determine whether or not to
   split tables. This option is only useful when querying the relation sizes on
   source database is costly.

   When ``--estimate-table-sizes`` is ommitted from the command line, then
   this environment variable is used.

   When this option is used, we run ``vacuumdb --analyze-only --jobs=<table-jobs>``
   command on the source database that updates the statistics for the number of
   pages for each relation. Later, we use the number of pages, and the size for
   each page to estimate the actual size of the tables.

   If you wish to run the ANALYZE command manually before running pgcopydb, you
   can use the ``--skip-analyze`` option or `PGCOPYDB_SKIP_ANALYZE` environment
   variable. This way, you can decrease the time spent on the migration.

PGCOPYDB_OUTPUT_PLUGIN

   Logical decoding output plugin to use. When ``--plugin`` is omitted from the
   command line, then this environment variable is used.

PGCOPYDB_WAL2JSON_NUMERIC_AS_STRING

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb uses the wal2json option ``--numeric-data-types-as-string``
   when using the wal2json output plugin.

   When ``--wal2json-numeric-as-string`` is ommitted from the command line
   then this environment variable is used.

PGCOPYDB_WAL_WORKERS

   Number of WAL workers, from 1 to 16.
   When ``--wal-workers`` is omitted from the command line, then this environment variable is used.
   Only ``pgcopydb clone`` and ``pgcopydb follow`` use it: ``pgcopydb snapshot --follow`` always sets up a single WAL worker.

PGCOPYDB_FOLLOW_MODE

   Follow pipeline, ``sqlite`` or ``performance``.
   When ``--follow-mode`` is omitted from the command line, then this environment variable is used.

PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES

   Tables that each get a WAL worker of their own.
   When ``--wal-high-traffic-tables`` is omitted from the command line, then this environment variable is used.

PGCOPYDB_DROP_IF_EXISTS

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb uses the pg_restore options ``--clean --if-exists`` when
   creating the schema on the target Postgres instance.

   When ``--drop-if-exists`` is ommitted from the command line then this
   environment variable is used.

PGCOPYDB_FAIL_FAST

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb sends the TERM signal to all the processes in its process
   group as soon as one process terminates with a non-zero return code.

   When ``--fail-fast`` is ommitted from the command line then this
   environment variable is used.

PGCOPYDB_FAIL_ON_FK_VIOLATION

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then a foreign key that rows of the target violate fails the post-data
   restore, as in previous releases, and the foreign keys are restored in
   one ``pg_restore`` pass. The default is false: such a foreign key is
   created ``NOT VALID``, or left out where Postgres refuses ``NOT VALID``,
   and reported in ``schema/fkeys-violated.json``. A foreign key that is
   left out makes the command exit with code 122 once its other steps are
   done.

   Setting this variable to true and passing ``--skip-fk-validation`` is
   refused: that option declines the check that this variable acts on, so
   the gate it asks for could never fire.

PGCOPYDB_SKIP_VACUUM

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb skips the VACUUM ANALYZE jobs entirely, same as when using
   the ``--skip-vacuum`` option.

PGCOPYDB_SKIP_ANALYZE

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean) then
   pgcopydb skips the ``vacuumdb --analyze-only`` commands entirely, same as
   when using the ``--skip-analyze`` option.

PGCOPYDB_SKIP_DB_PROPERTIES

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb skips the ALTER DATABASET SET properties commands that copy
   the setting from the source to the target database, same as when using
   the ``--skip-db-properties`` option.

PGCOPYDB_SKIP_CTID_SPLIT

  When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
  then pgcopydb skips the CTID split operation during the clone process,
  same as when using the ``--skip-split-by-ctid`` option.

PGCOPYDB_USE_COPY_BINARY

  When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
  then pgcopydb uses the COPY WITH (FORMAT BINARY) instead of the COPY
  command, same as when using the ``--use-copy-binary`` option.

PGCOPYDB_SNAPSHOT

  Postgres snapshot identifier to re-use, see also ``--snapshot``.

TMPDIR

  The pgcopydb command creates all its work files and directories in
  ``${TMPDIR}/pgcopydb``, and defaults to ``/tmp/pgcopydb``.

PGCOPYDB_LOG_TIME_FORMAT

  The logs time format defaults to ``%H:%M:%S`` when pgcopydb is used on an
  interactive terminal, and to ``%Y-%m-%d %H:%M:%S`` otherwise. This
  environment variable can be set to any format string other than the
  defaults.

  See documentation for strftime(3) for details about the format string. See
  documentation for isatty(3) for details about detecting if pgcopydb is run
  in an interactive terminal.

PGCOPYDB_LOG_JSON

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb formats its logs using JSON.

   ::

      {
        "timestamp": "2023-04-13 16:53:14",
        "pid": 87956,
        "error_level": 4,
        "error_severity": "INFO",
        "file_name": "main.c",
        "file_line_num": 165,
        "message": "Running pgcopydb version 0.11.19.g2290494.dirty from \"/Users/dim/dev/PostgreSQL/pgcopydb/src/bin/pgcopydb/pgcopydb\""
      }

PGCOPYDB_LOG_FILENAME

   When set to a filename (in a directory that must exists already) then
   pgcopydb writes its logs output to that filename in addition to the logs
   on the standard error output stream.

   If the file already exists, its content is overwritten. In other words
   the previous content would be lost when running the same command twice.

PGCOPYDB_LOG_JSON_FILE

   When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
   then pgcopydb formats its logs using JSON when writing to
   PGCOPYDB_LOG_FILENAME.

XDG_DATA_HOME

  The standard `XDG Base Directory Specification`__ defines several
  environment variables that allow controling where programs should store
  their files.

  __ https://specifications.freedesktop.org/basedir-spec/basedir-spec-latest.html

  .. epigraph::

      *XDG_DATA_HOME defines the base directory relative to which user-specific
      data files should be stored. If $XDG_DATA_HOME is either not set or empty,
      a default equal to $HOME/.local/share should be used.*

  When using Change Data Capture (through ``--follow`` option and Postgres
  logical decoding with `wal2json`__) then pgcopydb pre-fetches changes in
  JSON files and transform them into SQL files to apply to the target
  database.

  __ https://github.com/eulerto/wal2json/

  These files are stored at the following location, tried in this order:

    1. when ``--dir`` is used, then pgcopydb uses the ``cdc`` subdirectory
       of the ``--dir`` location,

    2. when ``XDG_DATA_HOME`` is set in the environment, then pgcopydb uses
       that location,

    3. when neither of the previous settings have been used then pgcopydb
       defaults to using ``${HOME}/.local/share``.

Examples
--------

::

   $ export PGCOPYDB_SOURCE_PGURI=postgres://pagila:0wn3d@source/pagila
   $ export PGCOPYDB_TARGET_PGURI=postgres://pagila:0wn3d@target/pagila
   $ export PGCOPYDB_DROP_IF_EXISTS=on

   $ pgcopydb clone --table-jobs 8 --index-jobs 12
   08:13:13.961 42893 INFO   [SOURCE] Copying database from "postgres://pagila:0wn3d@source/pagila?keepalives=1&keepalives_idle=10&keepalives_interval=10&keepalives_count=60"
   08:13:13.961 42893 INFO   [TARGET] Copying database into "postgres://pagila:0wn3d@target/pagila?keepalives=1&keepalives_idle=10&keepalives_interval=10&keepalives_count=60"
   08:13:14.009 42893 INFO   Using work dir "/tmp/pgcopydb"
   08:13:14.017 42893 INFO   Exported snapshot "00000003-000000EB-1" from the source database
   08:13:14.019 42904 INFO   STEP 1: fetch source database tables, indexes, and sequences
   08:13:14.339 42904 INFO   Fetched information for 5 tables (including 0 tables split in 0 partitions total), with an estimated total of 1000 thousands tuples and 128 MB on-disk
   08:13:14.342 42904 INFO   Fetched information for 4 indexes (supporting 4 constraints)
   08:13:14.343 42904 INFO   Fetching information for 1 sequences
   08:13:14.353 42904 INFO   Fetched information for 1 extensions
   08:13:14.436 42904 INFO   Found 1 indexes (supporting 1 constraints) in the target database
   08:13:14.443 42904 INFO   STEP 2: dump the source database schema (pre/post data)
   08:13:14.448 42904 INFO    /usr/bin/pg_dump -Fc --snapshot 00000003-000000EB-1 --section=pre-data --section=post-data --file /tmp/pgcopydb/schema/schema.dump 'postgres://pagila:0wn3d@source/pagila?keepalives=1&keepalives_idle=10&keepalives_interval=10&keepalives_count=60'
   08:13:14.513 42904 INFO   STEP 3: restore the pre-data section to the target database
   08:13:14.524 42904 INFO    /usr/bin/pg_restore --dbname 'postgres://pagila:0wn3d@target/pagila?keepalives=1&keepalives_idle=10&keepalives_interval=10&keepalives_count=60' --section pre-data --jobs 2 --use-list /tmp/pgcopydb/schema/pre-filtered.list /tmp/pgcopydb/schema/schema.dump
   08:13:14.608 42919 INFO   STEP 4: starting 8 table-data COPY processes
   08:13:14.678 42921 INFO   STEP 8: starting 8 VACUUM processes
   08:13:14.678 42904 INFO   Skipping large objects: none found.
   08:13:14.693 42920 INFO   STEP 6: starting 2 CREATE INDEX processes
   08:13:14.693 42920 INFO   STEP 7: constraints are built by the CREATE INDEX processes
   08:13:14.699 42904 INFO   STEP 9: reset sequences values
   08:13:14.700 42959 INFO   Set sequences values on the target database
   08:13:16.716 42904 INFO   STEP 10: restore the post-data section to the target database
   08:13:16.726 42904 INFO    /usr/bin/pg_restore --dbname 'postgres://pagila:0wn3d@target/pagila?keepalives=1&keepalives_idle=10&keepalives_interval=10&keepalives_count=60' --section post-data --jobs 2 --use-list /tmp/pgcopydb/schema/post-filtered.list /tmp/pgcopydb/schema/schema.dump
   08:13:16.751 42904 INFO   All step are now done,  2s728 elapsed
   08:13:16.752 42904 INFO   Printing summary for 5 tables and 4 indexes

     OID | Schema |             Name | Parts | copy duration | transmitted bytes | indexes | create index duration
   ------+--------+------------------+-------+---------------+-------------------+---------+----------------------
   16398 | public | pgbench_accounts |     1 |         1s496 |             91 MB |       1 |                 302ms
   16395 | public |  pgbench_tellers |     1 |          37ms |            1002 B |       1 |                  15ms
   16401 | public | pgbench_branches |     1 |          45ms |              71 B |       1 |                  18ms
   16386 | public |           table1 |     1 |          36ms |             984 B |       1 |                  21ms
   16392 | public |  pgbench_history |     1 |          41ms |               0 B |       0 |                   0ms


                                                  Step   Connection    Duration    Transfer   Concurrency
    --------------------------------------------------   ----------  ----------  ----------  ------------
      Catalog Queries (table ordering, filtering, etc)       source       119ms                         1
                                           Dump Schema       source        66ms                         1
                                        Prepare Schema       target        59ms                         1
         COPY, INDEX, CONSTRAINTS, VACUUM (wall clock)         both       2s125                        18
                                     COPY (cumulative)         both       1s655      128 MB             8
                             CREATE INDEX (cumulative)       target       343ms                         2
                              CONSTRAINTS (cumulative)       target        13ms                         2
                                   VACUUM (cumulative)       target       144ms                         8
                                       Reset Sequences         both        15ms                         1
                            Large Objects (cumulative)       (null)         0ms                         0
                                       Finalize Schema         both        27ms                         2
    --------------------------------------------------   ----------  ----------  ----------  ------------
                             Total Wall Clock Duration         both       2s728                        24
