pgcopydb follow
===============

The command ``pgcopydb follow`` replays the database changes registered at
the source database with the logical decoding plugin of your choice, defaulting
to `pgoutput`__ (built into PostgreSQL core since version 10). The
`test_decoding`__ and `wal2json`__ plugins are also supported.

__ https://www.postgresql.org/docs/current/protocol-logical-replication.html
__ https://www.postgresql.org/docs/current/test-decoding.html
__ https://github.com/eulerto/wal2json/


.. important::

   While the ``pgcopydb follow`` is a full client for logical decoding, the
   general use case involves using ``pgcopydb clone --follow`` as documented
   in :ref:`change_data_capture`.

When using Logical Decoding with pgcopydb or another tool, consider making
sure you're familiar with the `Logical Replication Restrictions`__ that
apply. In particular:

__ https://www.postgresql.org/docs/current/logical-replication-restrictions.html

 - DDL are not replicated.

   When using DDL for partition scheme maintenance, such as when using the
   `pg_partman`__ extension, then consider creating a week or a month of
   partitions in advance, so that creating new partitions does not happen
   during the migration window.

   __ https://github.com/pgpartman/pg_partman

 - Sequence data is not replicated.

   When using ``pgcopydb clone --follow`` (starting with pgcopydb version
   0.9) then the sequence data is synced at the end of the operation, after
   the cutover point implemented via the
   :ref:`pgcopydb_stream_sentinel_set_endpos`.

   Updating the sequences manually is also possible by running the command
   :ref:`pgcopydb_copy_sequences`.

 - Large Objects are not replicated.

 - ``TRUNCATE ... CASCADE`` is replayed without ``CASCADE``.

   With ``pgoutput`` and ``test_decoding``, the source lists every table that its ``TRUNCATE`` reached.
   pgcopydb truncates those tables on the target in one statement, with ``RESTART IDENTITY`` when the source used it.
   With ``wal2json``, pgcopydb truncates only the last table of the statement and never adds ``RESTART IDENTITY``.
   As in Postgres logical replication, the target does not cascade further: a target table that references them and was not truncated on the source makes the replay fail.

See the Postgres documentation page for `Logical Replication Restrictions`__
to read the exhaustive list of restrictions.

__ https://www.postgresql.org/docs/current/logical-replication-restrictions.html

.. _pgcopydb_follow:

pgcopydb follow
---------------

.. include:: ../include/follow.rst

Description
-----------

This command runs three concurrent subprocesses in two possible modes of
operation:

 * The first mode of operation is named *prefetch and catchup* where the
   changes from the source database are stored in intermediate JSON and SQL
   files to be later replayed one file at a time in the catchup process.

 * The second mode of operation is named *live replay* where the changes
   from the source database are streamed from the receiver process to the
   transform process using a Unix pipe, and then with the same mechanism
   from the transform process to the replay process.

Only one mode of operation may be active at any given time, and pgcopydb
automatically switches from one mode to the other one, in a loop.

The follow command always starts using the *prefetch and catchup* mode, and
as soon as the catchup process can't find the next SQL file to replay then
it exits, triggering the switch to the *live replay* mode. Before entering
the new mode, to make sure to replay all the changes that have been
received, pgcopydb implements an extra catchup phase without concurrent
activity.

Prefetch and Catchup
^^^^^^^^^^^^^^^^^^^^

In the *prefetch and catchup* mode of operations, the three processes are
implementing the following approach:

  1. The first process pre-fetches the changes from the source database
     using the Postgres Logical Decoding protocol and save the JSON messages
     in local JSON files.

  2. The second process transforms the JSON files into SQL. A Unix system V
     message queue is used to communicate LSN positions from the prefetch
     process to the transform process.

  3. The third process catches-up with changes happening on the source
     database by applying the SQL files to the target database system.

     The Postgres API for `Replication Progress Tracking`__ is used in that
     process so that we can skip already applied transactions at restart or
     resume.

     __ https://www.postgresql.org/docs/current//replication-origins.html

Live Replay
^^^^^^^^^^^

In the *live replay* mode of operations, the three processes are
implementing the following approach:

  1. The first process receives the changes from the source database using
     the Postgres Logical Decoding protocol and save the JSON messages in
     local JSON files.

     Additionnaly, the JSON changes are written to a Unix pipe shared with
     the transform process.

  2. The second process transforms the JSON lines into SQL. A Unix pipe is
     used to stream the JSON lines from the receive process to the transform
     process.

     The transform process in that mode still writes the changes to SQL
     files, so that it's still possible to catchup with received changes if
     the apply process is interrupted.

  3. The third process replays the changes happening on the source database
     by applying the SQL commands to the target database system. The SQL
     commands are read from the Unix pipe shared with the transform process.

     The Postgres API for `Replication Progress Tracking`__ is used in that
     process so that we can skip already applied transactions at restart or
     resume.

     __ https://www.postgresql.org/docs/current//replication-origins.html

Remote control of the follow command
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

It is possible to start the ``pgcopydb follow`` command and then later,
while it's still running, set the LSN for the end position with the same
effect as using the command line option ``--endpos``, or switch from
prefetch mode only to prefetch and catchup mode. For that, see the commands
:ref:`pgcopydb_stream_sentinel_set_endpos`,
:ref:`pgcopydb_stream_sentinel_set_apply`, and
:ref:`pgcopydb_stream_sentinel_set_prefetch`.

Note that in many case the ``--endpos`` LSN position is not known at the
start of this command. Also before entering the *prefetch and apply* mode it
is important to make sure that the initial base copy is finished.

Finally, it is also possible to setup the streaming replication options
before using the ``pgcopydb follow`` command: see the
:ref:`pgcopydb_stream_setup` and :ref:`pgcopydb_stream_cleanup` commands.

A column added while follow runs
--------------------------------

A column that is added to a table on the source and on the target while
``pgcopydb follow`` runs reaches the target in performance mode
(``--follow-mode performance``): pgoutput sends the new definition of the
table, and the changes after it carry the added column.

In sqlite mode, which is the default, the first definition that pgoutput sent
for a table wins for the rest of the run, as it does in the releases before
performance mode.

Replica Identity and lack of Primary Keys
-----------------------------------------

Postgres Logical Decoding works with replaying changes using SQL statements,
and for that exposes the concept of *Replica Identity* as described in the
documentation for the `ALTER TABLE ... REPLICA IDENTITY`__ command.

__ https://www.postgresql.org/docs/current/sql-altertable.html

To quote Postgres docs:

.. epigraph::

   *This form changes the information which is written to the write-ahead
   log to identify rows which are updated or deleted. In most cases, the old
   value of each column is only logged if it differs from the new value;
   however, if the old value is stored externally, it is always logged
   regardless of whether it changed. This option has no effect except when
   logical replication is in use.*

To support Change Data Capture with Postgres Logical Decoding for tables
that do not have a Primary Key, then it is necessary to use the ``ALTER
TABLE ... REPLICA IDENTITY`` command for those tables.

In practice the two following options are to be considered:

  - REPLICA IDENTITY USING INDEX index_name

	This form is prefered when a UNIQUE index exists for the table without a
	primary key. The index must be unique, not partial, not deferrable, and
	include only columns marked NOT NULL.

  - REPLICA IDENTITY FULL

	When this is used on a table, then the WAL records contain the old
	values of all columns in the row.

An UPDATE or a DELETE applies to the named table only, so the rows of the
tables that inherit from it on the target stay unchanged. A table that is
partitioned on the target is the exception: there the change reaches the
partition that holds the row.

Logical Decoding Pre-Fetching
-----------------------------

When using ``pgcopydb clone --follow`` a logical replication slot is created
on the source database before the initial COPY, using the same Postgres
snapshot. This ensures data consistency.

Within the ``pgcopydb clone --follow`` approach, it is only possible to
start applying the changes from the source database after the initial COPY
has finished on the target database.

Also, from the Postgres documentation we read that `Postgres replication
slots`__ provide an automated way to ensure that the primary does not remove
WAL segments until they have been received by all standbys.

__ https://www.postgresql.org/docs/current/warm-standby.html#STREAMING-REPLICATION-SLOTS

Accumulating WAL segments on the primary during the whole duration of the
initial COPY involves capacity hazards, which translate into potential *File
System is Full* errors on the WAL disk of the source database. It is crucial
to avoid such a situation.

This is why pgcopydb implements CDC pre-fetching. In parallel to the initial
COPY the command ``pgcopydb clone --follow`` pre-fetches the changes in
local JSON and SQL files. Those files are placed in the XDG_DATA_HOME
location, which could be a mount point for an infinite Blob Storage area.

The ``pgcopydb follow`` command is a convenience command that's available as
a logical decoding client, and it shares the same implementation as the
``pgcopydb clone --follow`` command. As a result, the pre-fetching strategy
is also relevant to the ``pgcopydb follow`` command.

The sentinel table, or the Remote Control
-----------------------------------------

To track progress and allow resuming of operations, pgcopydb uses a sentinel
table. The sentinel table consists of a single row with the following fields:

::

   $ pgcopydb stream sentinel get
   startpos   1/8D173AF8
   endpos     0/0
   apply      disabled
   write_lsn  0/0
   flush_lsn  0/0
   replay_lsn 0/0

Note that you can use the command ``pgcopydb stream sentinel get --json`` to
fetch a JSON formatted output, such as the following:

.. code-block:: json

   {
     "startpos": "1/8D173AF8",
     "endpos": "1/8D173AF8",
     "apply": false,
     "write_lsn": "0/0",
     "flush_lsn": "0/0",
     "replay_lsn": "0/0"
   }

On ``--resume``, setup preserves an existing sentinel, including its endpos, apply mode, and receive/apply positions.
If this process creates a new replication slot, setup can initialize a missing sentinel from the slot's start LSN.
A retained slot without a valid sentinel causes an error: its original progress cannot be inferred from the slot's creation LSN.
Catalog errors are fatal, not evidence of an interrupted initial setup.

The first three fields (startpos, endpos, apply) are specific to pgcopydb,
then the following three fields (write_lsn, flush_lsn, replay_lsn) follow
the Postgres replication protocol as visible in the docs for the
`pg_stat_replication`__ function.

__ https://www.postgresql.org/docs/current/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW

  - ``startpos``

    The startpos field is the current LSN on the source database at the time
    when the Change Data Capture is setup in pgcopydb, such as when using the
    :ref:`pgcopydb_stream_setup` command.

    Note that both the ``pgcopydb follow`` and the ``pgcopydb clone --follow``
    command implement the setup parts if the ``pgcopydb stream setup`` has not
    been used already.

  - ``endpos``

    The endpos field is last LSN position from the source database that
    pgcopydb replays. The command ``pgcopydb follow`` (or ``pgcopydb clone
    --follow``) stops when reaching beyond this LSN position.

    The ``endpos`` can be set at the start of the process, which is useful
    for unit testing, or while the command is running, which is useful in
    production to define a cutover point.

    To define the ``endpos`` while the command is running, use
    :ref:`pgcopydb_stream_sentinel_set_endpos`.

  - ``apply``

    The apply field is a boolean (enabled/disabled) that control the catchup
    process. The pgcopydb catchup process replays the changes only when the
    apply boolean is set to true.

    The ``pgcopydb clone --follow`` command automatically enables the apply
    field of the sentinel table as soon as the initial COPY is done.

    To manually control the apply field, use the
    :ref:`pgcopydb_stream_sentinel_set_apply` command.

  - ``write_lsn``

    The Postgres documentation for ``pg_stat_replication.write_lsn`` is:
    Last write-ahead log location written to disk by this standby server.

    In the pgcopydb case, the sentinel field write_lsn is the position written to the SQLite CDC store by the streaming process, which may still be in an uncommitted batch.
    In performance mode it is the position receive appended to the current spool segment, which may not be synced yet.

  - ``flush_lsn``

    The Postgres documentation for ``pg_stat_replication.flush_lsn`` is:
    Last write-ahead log location flushed to disk by this standby server

    In the pgcopydb case, the sentinel field flush_lsn tracks durable progress in the SQLite CDC store.
    The streaming process commits writes at every source COMMIT, at least every 10 seconds, and before closing or rotating the store.
    SQLite synchronous mode remains FULL, and flush_lsn advances only after the batch commits.
    Until replay_lsn is nonzero, replication feedback uses this committed flush position without claiming target replay progress.
    Once apply has initialized replay_lsn, feedback reports durable target progress and may acknowledge a primary keepalive when all stored COMMITs have been applied, no transaction is being received, and endpos is unset.
    The earlier prefetch acknowledgement may exceed this applied position, so wire flush reports can decrease at that transition even though the slot's confirmed_flush_lsn does not.
    The receiver checks retained CDC files at startup, including rotated files, before allowing this keepalive advancement.

    In performance mode flush_lsn is the commit position of the newest index record that receive has synced, and the write order of :ref:`raw_spool` makes that record proof that its frames and relation definitions are durable too.

  - ``replay_lsn``

    The Postgres documentation for ``pg_stat_replication.replay_lsn`` is:
    Last write-ahead log location replayed into the database on this standby server

    In the pgcopydb case, the sentinel field replay_lsn is the position applied to the target database, tracked using the SQLite CDC store and the Postgres API for `Replication Progress Tracking`__.

    __ https://www.postgresql.org/docs/current//replication-origins.html

    Apply writes a new replay_lsn at most once per second, and at once when it reaches endpos or exits, so replay_lsn can trail the target replication origin by about a second.

    In performance mode it is the same position, read from the raw spool rather than from the SQLite store, and it is the low-water mark that decides which spool segments cleanup may delete.

    The streaming process uses replay_lsn to certify its feedback to the source.
    The `pg_stat_replication`__ flush_lsn and replay_lsn may exceed sentinel.replay_lsn after a primary keepalive confirms progress through WAL with no pending replicated changes.
    This network feedback never advances the target replication origin or the apply cursor.
    Setting endpos disables new keepalive advancement, while feedback retains its last certified position.

    __ https://www.postgresql.org/docs/current/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW

As the pgcopydb streaming processes maintain the sentinel table on the
source database, it is also possible to use it to keep track of the logical
replication progress.

Options
-------

The following options are available to ``pgcopydb follow``:

--source

  Connection string to the source Postgres instance. See the Postgres
  documentation for `connection strings`__ for the details. In short both
  the quoted form ``"host=... dbname=..."`` and the URI form
  ``postgres://user@host:5432/dbname`` are supported.

  __ https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING

--target

  Connection string to the target Postgres instance.

--dir

  During its normal operations pgcopydb creates a lot of temporary files to
  track sub-processes progress. Temporary files are created in the directory
  specified by this option, or defaults to
  ``${TMPDIR}/pgcopydb`` when the environment variable is set, or
  otherwise to ``/tmp/pgcopydb``.

--restart

  When running the pgcopydb command again, if the work directory already
  contains information from a previous run, then the command refuses to
  proceed and delete information that might be used for diagnostics and
  forensics.

  In that case, the ``--restart`` option can be used to allow pgcopydb to
  delete traces from a previous run.

  Use :ref:`pgcopydb_stream_cleanup` with the original setup before restarting in an existing work directory.
  See :ref:`restarting_follow`.

--resume

  When the pgcopydb command was terminated before completion, either by an
  interrupt signal (such as C-c or SIGTERM) or because it crashed, it is
  possible to resume the database migration.

  When resuming activity from a previous run, table data that was fully
  copied over to the target server is not sent again. Table data that was
  interrupted during the COPY has to be started from scratch even when using
  ``--resume``: the COPY command in Postgres is transactional and was rolled
  back.

  Same reasonning applies to the CREATE INDEX commands and ALTER TABLE
  commands that pgcopydb issues, those commands are skipped on a
  ``--resume`` run only if known to have run through to completion on the
  previous one.

  Finally, using ``--resume`` requires the use of ``--not-consistent``.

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

--snapshot

  Instead of exporting its own snapshot by calling the PostgreSQL function
  ``pg_export_snapshot()`` it is possible for pgcopydb to re-use an already
  exported snapshot.

--plugin

  Logical decoding output plugin to use. The default is `pgoutput`__ which
  is built into PostgreSQL core (since Postgres 10) and does not require
  any extension installation on the source server. Using pgoutput avoids
  the need for superuser to install an extension and works with any
  PostgreSQL publication-based setup.

  It is also possible to use `test_decoding`__ (ships with Postgres core
  but does not support all data types as well as pgoutput) or `wal2json`__
  (an external extension). Both are still supported for backwards
  compatibility.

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

--replay-no-op-updates

  When set, pgcopydb replays UPDATE statements even when no column values
  changed between the old and new tuple. By default, such no-op UPDATEs are
  skipped as an optimisation (the default is appropriate for migration
  workloads where target triggers do not need to fire for every UPDATE).

  Enable this option when the target database has UPDATE triggers that must
  fire for every UPDATE, including those that do not change any column
  values. PostgreSQL's own logical replication always replays all UPDATEs;
  this option restores that behaviour.

  No-op UPDATEs arise most often with ``REPLICA IDENTITY FULL`` tables,
  where both the old and new full row are available for comparison.

--slot-name

  Logical decoding slot name to use. Defaults to ``pgcopydb``. which is
  unfortunate when your use-case involves migrating more than one database
  from the source server.

--create-slot

  Instruct pgcopydb to create the logical replication slot to use.

--endpos

  Logical decoding target LSN to use. Automatically stop replication and
  exit with normal exit status 0 when receiving reaches the specified LSN.
  If there's a record with LSN exactly equal to lsn, the record will be
  output.

  The ``--endpos`` option is not aware of transaction boundaries and may
  truncate output partway through a transaction. Any partially output
  transaction will not be consumed and will be replayed again when the slot
  is next read from. Individual messages are never truncated.

  In ``performance`` mode, see :ref:`raw_spool`, exit status 0 with endpos set
  means that apply recorded its finish at that endpos. A run that a signal
  stops short of endpos exits with an error and records none, and the next run
  resumes to endpos. A transaction that commits above endpos is left for a
  later run even when the spool holds all of it, so the origin can stay below
  endpos after a clean finish.

  See also documentation for `pg_recvlogical`__.

  __ https://www.postgresql.org/docs/current/app-pgrecvlogical.html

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

  Number of workers that apply changes, from 1 to 16.
  The default is 1, with one replication slot and one origin.
  In ``sqlite`` mode with a value above 1, the follow process supervises N WAL workers, and each of them runs its own receive and apply processes for the tables assigned to it.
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
  The post-data step leaves the foreign keys and their comments out, and once every worker reached endpos a second ``pg_restore`` pass creates and validates them, and keeps ``NOT VALID`` and ``NOT ENFORCED`` as on the source.
  ``pgcopydb follow`` reads them from ``schema/schema.dump`` in the work directory, as ``pgcopydb clone`` writes it, and fails at endpos when that file is missing.
  With a target that already has the foreign keys, as after ``pgcopydb clone`` without ``--follow``, a TRUNCATE of a referenced table on the source fails the worker of that table.
  Exit 0 means that the foreign keys exist, and a command that stops before that, on a signal or an error, exits with an error and logs ``Foreign keys are pending``.
  See :ref:`resuming_operations` for a rerun.

  In ``performance`` mode with multiple workers, one receiver uses one slot and one publication with the same name.
  A dispatcher assigns each complete transaction to one of the N workers, each with its own origin.
  The dispatcher uses row keys for keyed tables and can spread inserts to keyless tables across workers.
  It orders all changes to a table with a unique or exclusion constraint that the row key does not cover.
  It drains preceding work before applying changes to a barrier table.
  Barrier tables include materialized views and tables with replica-enabled triggers or rules on the table or a descendant.
  The post-data step of ``pgcopydb clone`` creates foreign keys before cutover.
  One worker applies a TRUNCATE covering related tables as a single statement.
  See :ref:`single_slot_endpos` for the cutover rules.

  .. caution::

     Change target triggers, rules, indexes and constraints before parallel performance follow starts or after cutover.
     A target change during a run can alter how transactions must be ordered without the dispatcher detecting it.

  .. warning::

     Frequent changes to barrier tables can make multiple workers slower than one.
     Each transition between barrier and regular transactions makes all workers commit pending work before dispatch continues.

  A value above 1 requires pgoutput, a publication that pgcopydb manages and a single database.
  Both modes limit the slot name to 51 bytes and the origin to 59 bytes.
  ``sqlite`` mode requires Postgres 13 or later on the source, and ``performance`` mode requires Postgres 12 or later on the target.
  Both modes reserve the suffixes ``_w<digits>`` and ``_t<digits>`` on slot and origin names.

--follow-mode

  Pipeline that the follow processes use, ``sqlite`` (the default) or ``performance``.
  ``sqlite`` is the SQLite CDC store, at every worker count.
  ``performance`` writes the raw spool of :ref:`raw_spool` and requires ``--plugin pgoutput``.
  The mode belongs to the work directory: a run whose mode differs from the recorded one is refused with ``Refusing the work directory:`` before it writes.
  A directory written by a pgcopydb that had no follow mode is a ``sqlite`` directory.

--wal-high-traffic-tables

  Comma-separated list of ``schema.table`` entries, without spaces, that each get a WAL worker of their own.
  The list requires ``sqlite`` mode and ``--wal-workers`` above 1.
  It holds at most as many entries as WAL workers and names each table once.

--verbose

  Increase current verbosity. The default level of verbosity is INFO. In
  ascending order pgcopydb knows about the following verbosity levels:
  FATAL, ERROR, WARN, INFO, NOTICE, DEBUG, TRACE.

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
  With multiple workers, ``sqlite`` uses one replication slot per worker and ``performance`` shares one slot.
  When ``--wal-workers`` is omitted from the command line, then this environment variable is used.
  Only ``pgcopydb clone`` and ``pgcopydb follow`` use it: ``pgcopydb snapshot --follow`` always sets up a single WAL worker.

PGCOPYDB_FOLLOW_MODE

  Follow pipeline, ``sqlite`` or ``performance``.
  When ``--follow-mode`` is omitted from the command line, then this environment variable is used.

PGCOPYDB_WAL_HIGH_TRAFFIC_TABLES

  Tables that each get a WAL worker of their own in ``sqlite`` mode.
  When ``--wal-high-traffic-tables`` is omitted from the command line, then this environment variable is used.

PGCOPYDB_SNAPSHOT

  Postgres snapshot identifier to re-use, see also ``--snapshot``.

PGCOPYDB_APPLY_GROUP_TXNS, PGCOPYDB_APPLY_GROUP_ROWS, PGCOPYDB_APPLY_GROUP_MS

  Apply commits up to this many source transactions, rows, or milliseconds
  of apply work in one target transaction, 100, 10000 and 200 by default.
  Set ``PGCOPYDB_APPLY_GROUP_TXNS`` to 1 to commit every source transaction
  on its own. A value that is not a positive integer is ignored with a
  warning. See :ref:`apply_groups`.

TMPDIR

  The pgcopydb command creates all its work files and directories in
  ``${TMPDIR}/pgcopydb``, and defaults to ``/tmp/pgcopydb``.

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
  logical decoding) then pgcopydb pre-fetches changes in JSON files and
  transform them into SQL files to apply to the target database.

  These files are stored at the following location, tried in this order:

    1. when ``--dir`` is used, then pgcopydb uses the ``cdc`` subdirectory
       of the ``--dir`` location,

    2. when ``XDG_DATA_HOME`` is set in the environment, then pgcopydb uses
       that location,

    3. when neither of the previous settings have been used then pgcopydb
       defaults to using ``${HOME}/.local/share``.
