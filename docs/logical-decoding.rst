.. _logical_decoding_internals:

Logical Decoding
================

This document records the detailed understanding of PostgreSQL logical decoding
LSN semantics, the replication protocol, and how pgcopydb exploits that
understanding to track progress and support user-defined ``endpos`` values
safely.

PostgreSQL WAL LSN semantics
-----------------------------

WAL record layout
~~~~~~~~~~~~~~~~~

PostgreSQL WAL is a packed byte stream.  Every record has two canonical
positions:

- **ReadRecPtr** — byte offset of the record's first byte, the "LSN" of that
  record.
- **EndRecPtr** — byte offset of the first byte immediately after the record
  (= ``ReadRecPtr`` of the next record, assuming MAXALIGN padding).

Because records are packed with no gaps (beyond alignment), consecutive WAL
records share a byte boundary::

    Record N starts at ReadRecPtr_N.
    Record N ends   at EndRecPtr_N  = ReadRecPtr_{N+1}.

Reorderbuffer fields for a logical transaction
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``ReorderBufferTXN`` struct (``reorderbuffer.h``) tracks three LSN values
per decoded transaction:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Field
     - Meaning
   * - first_lsn
     - ReadRecPtr of the first WAL record belonging to this XID (the BEGIN
       record)
   * - final_lsn
     - ReadRecPtr of the COMMIT record ("beginning of commit record")
   * - end_lsn
     - EndRecPtr of the COMMIT record = ReadRecPtr of the NEXT WAL
       record

The relationship ``end_lsn = final_lsn + sizeof(COMMIT_record)`` always holds.
``end_lsn`` is one byte past the COMMIT, which equals the start of whatever WAL
record follows.

LSN values on the replication protocol wire
--------------------------------------------

When a logical decoding plugin callback fires, ``ctx->write_location`` is set to ``txn->first_lsn`` (the start of the first record of the transaction) for the begin callback, to the LSN of the change for a change callback, and to ``txn->end_lsn`` (the byte immediately past the end of the COMMIT record) for the commit callback.
``WalSndPrepareWrite`` (``walsender.c``) embeds ``ctx->write_location`` as the ``dataStart`` field of the XLogData protocol message, which the replication client reads as ``cur_record_lsn``.
A message that a plugin prepares as not the last write of its callback gets ``dataStart`` 0/0 instead, as pgoutput does for RELATION and TYPE messages.

So the BEGIN header of pgoutput is not a property of the transaction:

- PostgreSQL 13 and 14 send BEGIN from the begin callback, with ``txn->first_lsn``.
- PostgreSQL 15 and later send BEGIN when the first change that passes the publication and its row filter arrives, with the LSN of that change.
- On every version, when the commit of the transaction carries a replication origin, an ORIGIN message follows BEGIN and the BEGIN header is 0/0.

pgcopydb does **not** pass ``include-lsn=true`` to wal2json, so wal2json does not embed an ``"lsn"`` field in its JSON output.
pgcopydb uses the raw protocol ``dataStart`` value as ``metadata->lsn`` for every message except a BEGIN at 0/0.
Receive holds a BEGIN back until the first change of its transaction arrives, and it stores a BEGIN at 0/0 at the LSN of that change.
Otherwise every such BEGIN would get the same key in ``output.db`` and replace the one before it, and apply would read a BEGIN at LSN 0 as no row at all.

For consecutive transactions N and N+1 when BEGIN carries ``txn->first_lsn``,
as test_decoding and pgoutput on 13 and 14 send it, COMMIT_N is delivered with
``dataStart = txn_N->end_lsn`` and BEGIN_{N+1} with ``dataStart =
txn_{N+1}->first_lsn``.  Because ``txn_N->end_lsn`` equals
``EndRecPtr(COMMIT_N)`` which equals ``ReadRecPtr`` of the next WAL record
which equals ``txn_{N+1}->first_lsn``, the two messages carry the same LSN
value.  This LSN collision is not an edge case but the guaranteed layout
whenever two transactions are consecutive in WAL; the
``ld_store_lookup_output_after_lsn`` cursor handles it by using ``>=`` when
filtering for BEGIN rows (so that the next transaction's BEGIN is included at
exactly that LSN) and strict ``>`` for KEEPALIVE and COMMIT rows (which can
share an LSN with the preceding COMMIT without being the next transaction's
BEGIN).

Replication feedback and safe restart points
---------------------------------------------

The `PostgreSQL streaming replication protocol <https://www.postgresql.org/docs/current/protocol-replication.html>`_ requires periodic standby status updates reporting received, flushed, and applied LSN positions.
pgcopydb sends one every 10 seconds, or every half of the source ``wal_sender_timeout`` when that is shorter.
A receive that is slow to write its spool reads the walsender's keepalive requests late, so it cannot rely on answering them in time.
For logical replication, PostgreSQL uses the reported flush LSN to advance the slot's ``confirmed_flush_lsn``, which only increases.
On reconnect, streaming starts at the greater of the requested start position and ``confirmed_flush_lsn``.
The receiver must therefore account for changes already stored locally that the server may not send again.

``sentinel.replay_lsn`` records durable target progress.
Apply writes a new value at most once a second, and at once when it reaches endpos or exits, so it can trail the target origin by about a second and never leads it.
The SQLite apply path uses ``synchronous_commit=on``, drains the pipeline, and sends ``SET CONSTRAINTS ALL IMMEDIATE``, the origin setup, and the COMMIT as one simple query before publishing the source COMMIT LSN.
In performance mode receive reports a flush position only after it has synced the segment, the relation log and the index record of a transaction, so a position it reports is always readable again after a crash.
PostgreSQL 16 and later advance the origin when a transaction aborts after its origin setup.
So the server never gets the setup without the COMMIT, and deferred triggers and constraint checks run before the setup.
When that query fails, apply moves the origin back to ``previousLSN`` before it exits.
That is the origin position apply started from, the last COMMIT LSN it applied, or a later SWITCH or ENDPOS position it reached without a commit.
Before any data commit, apply can publish the initialized replication-origin position without a user write.
On restart, ``setupReplicationOrigin`` reads ``pg_replication_origin_progress()`` and sets ``context->previousLSN`` from that authoritative target position.
KEEPALIVE rows have a separate cursor and never advance ``previousLSN``, the target origin, or ``sentinel.replay_lsn``.

The receiver tracks three positions for feedback:

* ``P`` is the durable apply position from ``sentinel.replay_lsn``, zero until initialized.
* ``C`` is the highest actual COMMIT LSN received into the output spool and still relevant to apply, whether or not its output batch has committed yet.
  It uses the same ``metadata->lsn`` representation as output and apply, and excludes skipped empty or filtered transactions.
* ``K`` is the highest genuine primary keepalive LSN received on this replication connection, whether or not the server requested a reply.
  Raw XLogData positions and synthetic KEEPALIVE rows do not set ``K``.

Before receiving, pgcopydb scans the COMMIT rows in every relevant ``cdc_files`` entry, including rotated output files.
It excludes only closed files whose endpos is strictly below durable apply progress, using the same rule as CDC cleanup.
A source-catalog write transaction freezes ``P`` during the scan; it does not lock filesystem unlink operations.
Cleanup using an already captured horizon ``R <= P`` can remove only closed files with ``endpos < R``, which the scan excludes.
Holding ``P`` fixed prevents other scan candidates from becoming eligible for cleanup.
An empty spool is valid only after these reads succeed.
During streaming, ``C`` increases when receive reads a non-skipped COMMIT, before the output SQLite transaction holding it commits.
A higher ``C`` only holds promotion back, so raising it early is the safe side: raised at the SQLite commit, it would let feedback pass a COMMIT that a crash can still discard.

Receive commits the output spool in groups.
A source COMMIT ends a source transaction inside the open SQLite transaction, which commits when the replication socket is drained, when it is 50 ms old, at every flush and close, and before an output file rotation.
The output spool stays at ``synchronous=FULL``, so transform and apply only read durable rows, and a spool-only flush acknowledgement always follows a commit.
When a streaming attempt fails, receive rolls the open batch back and resets its written position to the last committed one, so ``pipeline_state`` never records an end position covering discarded transactions.
Receive stops retrying when an attempt fails without making progress, and that check compares the received position, which keepalives raise, not the reset one.
Two connection drops in a row with no replicated transaction between them therefore still reconnect, as long as the source keeps writing WAL.

.. warning::

   Invalid filenames, missing or unreadable required spool files, and failed catalog queries stop receiver startup.
   Required files may contain acknowledged transactions that PostgreSQL will not resend, so disabling keepalive promotion is not a safe fallback.
   Cleanup-orphaned catalog entries do not block startup when the closed-file ``endpos < P`` rule proves they are already applied.

With initialized ``P > 0``, feedback normally reports ``P``.
It may also advance the network flush and replay positions to ``K`` when startup accounting is complete, ``C <= P``, no transaction is being received, and endpos is unset.
This lets feedback cover WAL with no pending replicated changes without claiming that a target data transaction committed at ``K``.
Once ``P`` is initialized, the receiver retains its last certified replay position as a monotonic floor for the lifetime of the receiver process, including connection retries.
It never advances that certified position from raw spool flush progress.
The receiver refreshes the sentinel before constructing a feedback packet.
A failed sync stops the send because the current flush value may still be raw spool progress rather than certified target progress.
A failed keepalive spool write also aborts the streaming attempt; existing error handling rolls back any open output batch before retrying or exiting.

Before ``P`` is initialized, receive and prefetch keep their spool-only flush acknowledgements and report no target replay progress.
A prefetch acknowledgement ``W`` can exceed the later applied ``P``, so wire flush reports may decrease when switching to certified replay feedback.
This is why startup cannot initialize ``C`` to zero without checking old spool files: PostgreSQL may already have acknowledged those COMMITs while apply was still disabled.
On a connection retry, the receiver clears ``K`` but retains ``C`` and its certified feedback floor.
A process restart reconstructs ``C`` from the retained catalogs and requires a new primary keepalive before promoting feedback beyond ``P``.

.. _value_text_pin:

Value text on the replication connection
----------------------------------------

The walsender prints every value with its own session settings, and a role, a
database or a reload can change them between two connections.
The raw spool of ``--follow-mode performance`` keeps that text, so a change of
``TimeZone`` or ``bytea_output`` would give the same row two different key
texts in one spool, and the statements built from them would no longer match.

So on the raw path, receive pins five settings on the replication connection
before ``START_REPLICATION``: ``extra_float_digits``, ``IntervalStyle``,
``DateStyle``, ``bytea_output`` and ``TimeZone``.
It pins them again on every reconnect, and a failed ``SET`` ends the start.
These are the settings ``pgcopydb compare data`` pins for the same reason.
``--follow-mode sqlite`` keeps the connection it always had.

.. _apply_groups:

Apply groups
------------

Apply commits several source transactions in one target transaction, a group.
A group closes after 100 source transactions, 10000 rows or 200 ms (``PGCOPYDB_APPLY_GROUP_TXNS``, ``PGCOPYDB_APPLY_GROUP_ROWS``, ``PGCOPYDB_APPLY_GROUP_MS``).
It also closes at endpos, before a KEEPALIVE, and when the transform has no further complete transaction to hand over.
A group commits through the single query described above (``SET CONSTRAINTS ALL IMMEDIATE``, the origin setup and the COMMIT) with the origin at the last member's COMMIT LSN, and ``previousLSN`` moves only when it succeeds.
So a refused group leaves none of its rows on the target and the origin before the group.
A stop signal leaves an open group uncommitted, and the next run applies it again from the origin.
PostgreSQL refuses a TRUNCATE while deferred trigger events are pending in its transaction, so a member after the first that holds a TRUNCATE or a ROLLBACK row starts a new group.
The members before it commit first; when rows of that member were already sent, the group rolls back and they are applied again without it.
Deferred triggers on the target fire at the group COMMIT, so they see the rows of every member.
A group can stay open on the target while apply transforms the next source transaction, so on PostgreSQL 17 and later the apply session sets ``transaction_timeout`` to 0.
Apply sends no pipeline sync inside a group, so the target never reports it idle and ``idle_in_transaction_session_timeout`` does not end it.
``PGCOPYDB_APPLY_GROUP_TXNS=1`` commits every source transaction on its own.

Performance mode groups the same way and reads its members from the raw spool instead of ``replayDB``.
A group closes at the cut, at a group limit, and before a member that has to be applied alone.
It has no KEEPALIVE row to close at, because a keepalive is a marker frame in the spool and not a transaction.

Why pgcopydb supports endpos mid-transaction
---------------------------------------------

The user-supplied ``--endpos`` LSN is a raw WAL position snapshotted with
``pg_current_wal_lsn()``.  PostgreSQL makes no guarantee that this snapshot
lands at a transaction boundary; it can fall:

- **Before any open transaction** (between consecutive committed transactions)
- **Inside an uncommitted transaction** (past a BEGIN but before its COMMIT)
- **Exactly at a COMMIT boundary** (rarest case; ``COMMIT.end_lsn``)

Rejecting non-boundary endpos values would force operators to coordinate
with source workload — impractical.  Instead pgcopydb handles all three cases:

.. list-table::
   :header-rows: 1
   :widths: 20 30 30 20

   * - Case
     - Condition
     - apply action
     - ``replay_lsn``
   * - At boundary
     - ``endpos = COMMIT.end_lsn``
     - stop after that commit
     - ``= endpos`` ✓
   * - Between txns (Guard 2)
     - ``endpos < beginLSN_next``
     - stop before next txn
     - stays at ``last_commit``
   * - Mid-transaction
     - ``beginLSN < endpos < commitLSN``
     - apply full txn, stop
     - stays at ``commitLSN`` (> endpos)

If receive stops before a transaction's COMMIT reaches the spool, apply leaves that transaction unapplied.
If the complete transaction is already in the spool, apply can commit it in full before stopping.
Neither path fabricates applied progress at endpos.

The three cases above are the rules of ``sqlite`` mode.
In ``performance`` mode, see :ref:`raw_spool`, one worker applies a transaction if and only if its commit position is at or below the cut, and the cut is the larger of endpos and the commits the worker already made.
The spool indexes a transaction by its commit, so a transaction that begins below endpos and commits above it stays unapplied even when the whole transaction is in the spool, and a raised endpos applies it.
Taking the larger of the two keeps the target on a prefix of the source when endpos arrives after a commit above it: the cut never falls below what the target holds, and the origin ends above endpos.

Internal model for endpos tracking
------------------------------------

pgcopydb tracks two separate concerns:

PostgreSQL-facing feedback
~~~~~~~~~~~~~~~~~~~~~~~~~~

Setting endpos disables new keepalive-based feedback advancement.
The receiver continues to report durable apply progress with its previous certified feedback position as a floor.
That network position does not change the target origin or prove that endpos has drained.

Internal endpos-reached signal
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Indicates that the pipeline has processed everything it should process up to
the user's ``endpos``, regardless of where ``endpos`` fell relative to
transaction boundaries.

This signal flows through two mechanisms:

**a.** ``sentinel.replay_lsn >= sentinel.endpos`` is the primary check.
It fires when the last durable applied commit covers endpos.

**b.** ``pipeline_state["apply"].run_state = 'done'`` with ``sentinel.endpos != 0`` is the secondary check.
It covers a clean drain when endpos falls between or inside transactions without an applied COMMIT at endpos.
Apply also marks itself ``'done'`` when a signal stopped it, so (b) alone does not prove a drain.

``follow_reached_endpos`` checks (a) first; if (a) misses, it checks (b).
A ``sqlite`` WAL worker uses (b) only, because its apply marks itself ``'done'`` at endpos only, see :ref:`wal_workers_endpos`.

A run on the raw spool uses (b) alone, and with the endpos it served.
The apply row holds ``'done'`` and that endpos only after the run has finished its cut, see :ref:`single_slot_endpos` for multiple workers.
Its replay_lsn can hold a commit above endpos, which would make (a) report an endpos the run never drained to, and every other exit leaves the row with ``'error'``.
So exit code 0 with endpos set implies the marker, a run that a signal stops short of endpos exits with an error, and a resume reads the marker to decide whether it is done.

Transform exit for mid-transaction endpos
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When inline transform detects that receive has finished but the current XID's COMMIT has never arrived (``pending_xid != 0`` after receive-done):

1. ``ld_store_iter_output`` sets ``specs->private.midTxnEndpos = true``.
2. The apply driver sees the flag and stops without advancing ``previousLSN`` to endpos.
3. Apply publishes its last durable COMMIT position and records a clean exit in ``pipeline_state``.

Receive signals completion over the receive-to-apply lifecycle pipe, or through its durable pipeline state when no pipe is available (see :ref:`pipe_protocol`).

Apply exit for mid-transaction and between-transaction endpos
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

**Guard 2** (``endpos < beginLSN``): endpos lies before the next transaction's BEGIN.

- ``context->previousLSN`` is not advanced to ``endpos``.
- ``stream_apply_sync_sentinel()`` is called with ``previousLSN = last_commit``.
- ``sentinel.replay_lsn = last_commit_lsn``.
- ``context->reachedEndPos = true``; loop exits.
- ``pipeline_state_end("apply", last_commit_lsn, true)`` records the clean exit.

**No rows after receive finishes**: the straddling transaction has no COMMIT in the output table.

- Same as Guard 2: ``previousLSN`` not modified, ``replay_lsn = last_commit``.
- ``pipeline_state_end("apply", last_commit_lsn, true)``.

In both cases ``follow_reached_endpos`` catches completion via the secondary
pipeline_state check, not via ``replay_lsn >= endpos``.

Apply driver loop
~~~~~~~~~~~~~~~~~

The apply process runs a single driver loop.  Each iteration:

1. snapshots the in-memory ``pipeline_state`` for the ``apply`` process;
2. dispatches the **transform stage** (``outputDB`` → ``replayDB``), which
   updates that in-memory state for every complete transaction it writes;
3. dispatches the **replay stage** (``replayDB`` → target), which updates the
   state for every transaction it commits; then
4. compares the post-iteration state against the snapshot.

The loop only evaluates its terminal conditions (endpos reached,
mid-transaction endpos, or receive done) when an iteration makes **no**
progress.  This guarantees that a transaction the transform stage has just
produced is always consumed by the replay stage before the loop can declare
itself done — in particular when ``endpos`` lands exactly on a ``COMMIT``
boundary, which is the value ``pg_current_wal_flush_lsn()`` returns right
after a committed batch.

The in-memory ``pipeline_state`` is checkpointed to ``sourceDB`` periodically
and once more at end of processing, rather than once per transaction.

Performance mode has no transform stage. With one worker, the driver reads the transaction index
in commit order, decodes the frames of one transaction, and sends the statements
of that transaction to the target. There is no stage boundary to make progress
across, so the loop ends when the index holds no further record below the cut.
The ``apply`` row of ``pipeline_state`` then records the cut it reached, where
the SQLite path records the last COMMIT it applied.

With multiple workers, the dispatcher reads the transaction index in commit order and writes each assignment durably before the worker can send the transaction to the target.
Each worker decodes and applies its own assignments, waiting for earlier transactions that change the same row or depend on the same table.
See :ref:`resuming_operations` for the files and target state the workers need on resume.

Restart safety
~~~~~~~~~~~~~~

Apply restarts from the target replication origin, not a keepalive or endpos marker.
Receive accounts for every relevant retained output file before certifying new keepalive feedback.
Transactions already acknowledged during prefetch remain available in that spool even when PostgreSQL does not redeliver them.
The BEGIN cursor uses ``>=`` so it includes a next transaction beginning exactly at the previous COMMIT LSN.
An incomplete transaction can be completed by redelivery without advancing the apply cursor past its missing COMMIT.

In performance mode the answer is a different one, because the spool is a set of files and not an SQLite store.
A complete transaction is one index record, and an incomplete one has none, so there is nothing to complete by redelivery.
Receive skips a BEGIN whose ``final_lsn`` is at or below the last complete transaction, which is how it drops what the walsender sends a second time.

Receive syncs a segment, then the relation log, and only then writes and syncs the index records of that batch, so an index record that reads back proves that the frames it names and the relation records before it are on disk.
A kill leaves at most frames that no index record names, and the next start cuts the segment back to the last record it can read, which the source sends again.
A power loss can also drop bytes that were written and not yet synced, and a file whose directory entry was never synced.
The start cuts those tails too, and it refuses the spool when such a cut would fall below the position the replication slot confirmed as flushed, because the source no longer sends what is below it.

Segment cleanup deletes a segment only when the segment after it ends at or below the stored replay position, and it unlinks the index file before the segment.
A kill inside a pass therefore leaves at most the lowest segment without its index file.
The next start removes that leftover, but only when the stored replay position says the target applied every transaction of the segment after it.
Otherwise the leftover is damage and not a leftover, and the start refuses it with both positions in the message.

The one worker commits a group and then stores its replay position, so a kill between the two leaves the target origin ahead of the stored position.
The next run reads that origin, and it reads it only after it took the origin session, which succeeds once the backend of the killed run is gone and its last commit is settled.
A start whose origin is below the stored replay position is refused: the target lost commits that the spool no longer holds.

.. _raw_spool:

Raw spool (performance mode)
----------------------------

With ``--follow-mode performance`` and ``--plugin pgoutput``, receive writes no SQLite spool.
It appends the replication stream to numbered segment files in the CDC directory, and keeps an index beside each segment and one relation log for the spool:

- ``<seq>.seg`` holds the stream as frames. A frame is the length of the message, the message, and the CRC-32C of both.
  Kind ``w`` is the CopyData message as it arrived, the 25-byte XLogData header followed by the ``pgoutput`` message.
  Kind ``k`` is a keepalive marker that receive writes itself, with the position and the send time.
- ``<seq>.idx`` holds one 72-byte record per complete transaction, in commit order: the sequence number, the xid and the change count, the begin and end offset in the segment, ``final_lsn`` from the BEGIN body, the end LSN of the commit record, the commit time, the synced length of the relation log, and the CRC-32C.
- ``relation.log`` holds every RELATION and TYPE message, each with the position it was logged at, its length, the message unchanged, and the CRC-32C.
  Apply needs it after a restart, because the walsender sends a relation definition once per connection.

A frame keeps the value text the walsender printed, so receive pins the settings of that connection: see :ref:`value_text_pin`.

Receive syncs in this order, and only then reports a flush position: the segment, the relation log, then the index record.
A reader therefore never meets an index record whose frames or relation definitions are missing.
``pgcopydb list spool`` prints the index records of a work directory and reads no frame.
``pgcopydb stream prune`` removes a closed segment, the index file first so that every index file left has its segment, once the stored low-water mark is above that segment's last commit.

The segment number, not a file pair, is the unit of rotation and of cleanup, and the relation log stays as long as the spool does.
Each apply worker restarts from its own target replication origin and skips assigned transactions at or below that position.

.. _wal_workers_endpos:

One endpos for several WAL workers
----------------------------------

In ``sqlite`` mode with ``--wal-workers`` above 1, each WAL worker decodes its own replication slot, and pgoutput sends a transaction to a worker only when the transaction changes a table of that worker.
The BEGIN of that stream is at the first change the worker gets, so one source transaction has a different BEGIN position in each stream.
Its commit LSN, the end of its COMMIT record, is the same in every stream.

A WAL worker therefore stops before any transaction that commits past endpos: Guard 2 compares endpos with the commit LSN, and the mid-transaction case, which applies the whole transaction, never happens.
We cut on the commit LSN because the BEGIN rule lets one worker apply its part of a transaction that spans two workers, while the other worker stops before its part.
Once receive knows endpos it spools nothing past it, but an endpos set later can leave transactions that commit past it in a spool, so apply stops before those too.

Receive reads endpos from the sentinel when it sends its status, so the keepalive that already passed a new endpos can have arrived before that read.
A walsender sends nothing more to an idle client that has confirmed the position it sent, which would leave the worker waiting for a record that a quiet source never writes.
The status that carries a changed endpos therefore asks the walsender for a reply, and receive stops on the keepalive that answers it.

A WAL worker that stopped at endpos moves its replication slot on the source and its replication origin on the target to endpos.
After a clean finish every origin equals endpos, also for a worker whose tables saw no change, unless endpos falls inside a COMMIT record, see below.
The worker moves them only when all of the following hold in the same run:

1. receive signalled over the lifecycle pipe that it is done at endpos, which it never does after a signal;
2. the spool holds no complete transaction committing at or below endpos that apply did not apply;
3. no signal asked the worker to stop.

Apply then waits until the walsender of receive releases the slot and calls ``pg_replication_slot_advance()``, then commits an empty transaction with ``pg_replication_origin_xact_setup()`` at endpos on its own session and records the slot position as its ``replay_lsn``.
Apply sends that commit as one simple query, as it does for a group of applied transactions, and reads its result before it goes on: a target session lost meanwhile fails the worker instead of marking it done.
We move the slot first, so that a stop or an error between the two steps leaves the origin behind, and the next run moves both again.
Only then does apply mark itself ``'done'`` at endpos; a stop by a signal, an error, or a missing condition marks it ``'error'``.
A resume that finds the origin of a worker already at endpos has nothing to apply, so the second condition holds, and it moves the slot of that worker to endpos once the other two hold, as after a run that applied a commit at endpos and stopped before it moved the slot.
This is safe because an origin reaches endpos only through an applied commit or through this move, so the target already has every transaction that commits at or below endpos.

Endpos can fall inside the COMMIT record of a transaction, as a hand-typed LSN or a flush position at a page boundary can.
That transaction commits past endpos, and receive drops its COMMIT, but the walsender decides to skip a transaction by where its COMMIT record starts.
A slot confirmed at endpos would skip it for good when endpos is raised later.
Receive therefore reads the start of the COMMIT record from the BEGIN message of the open transaction and sends it to apply as a second LSN on the lifecycle pipe.
Apply moves the slot, the origin and ``replay_lsn`` only up to that LSN, and still marks itself ``'done'`` at endpos.
The origin stays there too, because a later run starts its ``replay_lsn`` from the origin, and receive confirms ``replay_lsn`` to the slot.

The supervisor records the endpos each worker finished at, and reads endpos again from the sentinel of the work directory after the last worker exited.
The run is done when every worker finished at that endpos.
Only then does the supervisor write the lowest ``replay_lsn`` of the workers to the work directory, because a resume that reads a ``replay_lsn`` at endpos stops at once as finished.
When endpos moved after a worker finished, or when its receive signalled done below endpos or not at all, the supervisor starts that worker again on its own catalog, slot and origin.
Receive signals nothing when a signal stopped it short of endpos, or when endpos moved past its stop record during its last flush; apply then stops waiting once receive recorded that it is done.
When endpos is set below the ``replay_lsn`` of a worker, the run fails, because the target cannot un-apply changes past endpos.

Two guards stop a run that would otherwise duplicate or lose changes:

- Receive fails on a RELATION message for a table that the assignment gives to another worker, as when a table of one worker is attached as a partition of a partitioned table of another worker.
  A table that the assignment gives to no worker, such as a partition created during the run, comes only through the publication of its partitioned table, so its worker applies it as one worker would, and logs a NOTICE.
  Receive fails instead when the catalog of its worker holds no assignment at all, which would otherwise read every table as assigned to no worker.
- Each worker at start, and the supervisor before it reports done, checks that the publications of each worker exist, publish its tables, and publish no table of another worker.
  Postgres 18 skips a dropped publication with a warning and streams on, which would lose the changes of its table without an error.

.. _single_slot_endpos:

One cut for performance workers
--------------------------------

In ``performance`` mode with multiple workers, one receiver serves one replication slot and the dispatcher assigns whole transactions from that stream.
When the supervisor sees endpos, it holds dispatch and lets every apply worker finish its current transaction, commit its open group and report its progress.
The supervisor sets the cut to the greater of endpos and the highest progress any worker reported.
The sentinel keeps the requested endpos, and the dispatcher and workers use the cut to apply only transactions with a commit LSN at or below it.

The supervisor finishes after receive confirms it has drained, all transactions through the cut have been applied and every worker is idle.
Each worker moves its origin to the confirm LSN, which is the cut or the start of the COMMIT record when the cut falls inside it.
The supervisor then records completion and releases the sentinel replay LSN.
It leaves the source slot at the position confirmed during streaming.
A signal that stops the run short of completion leaves the done marker unset and the command exits with an error if endpos is set.

.. _pipe_protocol:

The receive→apply lifecycle pipe
--------------------------------

Alongside the LSN bookkeeping above, the ``receive`` and ``apply`` workers need
one small piece of direct coordination: ``apply`` must learn, with minimal
latency, that ``receive`` has reached the end position and will produce no
further changes. Like the rest of the pipeline this is a deliberate design
choice worth recording.

In the SQLite CDC model the change data itself never travels between the two
workers directly. ``receive`` records decoded changes into the *output* store
and ``apply`` reads from there, transforms the rows inline, and writes them to
the target; concurrent access to those stores is serialised by a shared write
semaphore. The only thing the workers exchange directly is the *"I am done"*
signal.

That single fact is delivered over a one-way pipe from ``receive`` to ``apply``.
The pipe carries exactly one message for its whole lifetime: the final LSN that
``receive`` stopped at, in effect *"I am done, at position X"*. ``apply``
checks the pipe on every pass and waits on it, up to 100 ms, only after a pass
that found nothing to do, so it wakes immediately when the signal arrives
instead of discovering completion by polling.

This follows the pattern PostgreSQL uses for postmaster-death detection — the
"death watch" pipe behind ``PostmasterIsAlive()``. The upstream process holds
the write end open for its entire run and closes it on exit, while the
downstream process watches the read end for readiness:

- a readable pipe **with data** is the normal *"done at LSN X"* hand-off;
- a closed pipe **with no data** (end-of-file) means the upstream went away
  unexpectedly.

pgcopydb layers the final-LSN payload on top of that bare death-watch so that
``apply`` can also drain cleanly up to the right transaction boundary, rather
than merely learning *that* the upstream is gone.
Receive stops at the first record past endpos without writing it, and then the
payload is endpos itself.
A ``sqlite`` WAL worker adds a second LSN in the same write: how far its slot may be confirmed, see :ref:`wal_workers_endpos`.
Before it stops, receive reads endpos from the sentinel again, and when endpos
has moved to or past that record it streams on.

The pipe is purely a latency optimisation, and it exists only when ``receive``
and ``apply`` run together under the same follow supervisor. When ``apply`` (or
``stream catchup``) runs on its own, there is no live pipe; it instead consults
the durable ``pipeline_state`` record that ``receive`` leaves behind in the
source catalog to decide when the upstream has finished. Unexpected upstream
death is, in the live case, caught by the supervisor monitoring its children.
The follow supervisor keeps the write end open, so there the pipe never reaches
end-of-file.

Invariant summary
-----------------

.. list-table::
   :header-rows: 1
   :widths: 30 25 25 20

   * - Value
     - Advances at
     - Never set to
     - Drives
   * - Network flush/replay LSN (``P > 0``)
     - durable apply or certified primary keepalive
     - uncertified raw receive position as replay
     - source slot feedback
   * - ``sentinel.replay_lsn``
     - origin initialization or confirmed target COMMIT, at most once a second
     - keepalive or fabricated endpos
     - ``follow_reached_endpos`` check (a)
   * - ``pipeline_state["apply"].run_state``
     - process exit (``'done'``/``'error'``)
     - success after interruption
     - ``follow_reached_endpos`` check (b)
   * - ``context->previousLSN``
     - target Postgres COMMIT confirmed
     - mid-txn or between-txn endpos
     - apply replay cursor; origin restart

A ``sqlite`` WAL worker sets its slot, ``context->previousLSN``, its origin and ``sentinel.replay_lsn`` at endpos only once the conditions in :ref:`wal_workers_endpos` hold, or all four at the start of a COMMIT record that endpos falls inside.

The table describes sqlite mode.
In performance mode, the network flush position comes from the synced index, and each apply cursor comes from its target origin.
With one worker, the origin moves at confirmed group commits.
With multiple workers, the sentinel replay LSN tracks the low-water mark, and origins also move in the finish described in :ref:`single_slot_endpos`.
On resume the done marker identifies the endpos that the last completed run served.
