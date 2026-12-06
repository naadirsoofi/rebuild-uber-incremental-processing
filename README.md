# rebuild-uber-incremental-processing

A small rebuild of Uber's [Hudi: Uber Engineering's Incremental Processing Framework on Apache Hadoop](https://www.uber.com/blog/hoodie/) (Prasanna Rajaperumal and Vinoth Chandar, 2017), on SQL Server.

Uber's batch jobs recomputed whole partitions every few hours, and late-arriving trips kept changing old partitions. Hudi lets a dataset take upserts and deletes every few minutes, records each write batch as a commit on a timeline, and lets a downstream job ask for only the records that changed since its last run. That job then updates its own output instead of recomputing it.

This repo keeps the hard part: eight writers upsert, correct and delete trips in batches (one in ten rolls back on purpose), while six downstream consumers pull "everything since my last pull" and keep a per-city, per-day total current. Every consumer's end state is checked against what the writers know they committed.

## The pieces

| Hudi | This rebuild |
|---|---|
| Commit timeline: a batch is visible only once its commit file lands | `dbo.Commits`: each batch writes its commit row last, in the same transaction as its data |
| Upsert, with an index to find the file holding a key | `MERGE` on the primary key, from a JSON batch (`OPENJSON`) |
| Deletes | Tombstones (`IsDeleted = 1`) so a pull can see them |
| Failed commits are ignored and rolled back | A failed batch rolls back and leaves neither rows nor a commit |
| Incremental view: records changed between two commit times | `dbo.PullChanges`: changes since the consumer's watermark, applied downstream in one transaction |
| Chained incremental jobs | `dbo.DailyTotals`: only the city-day groups a pull touched are recomputed |

Three ways to pull, each run under READ COMMITTED (locking) and under SNAPSHOT:

| Consumer | Reads | Moves its watermark to |
|---|---|---|
| naive | rows with `RowVer` above the watermark | the highest `RowVer` it saw |
| minactive | rows with `RowVer` between the watermark and `MIN_ACTIVE_ROWVERSION()` | just below that bound |
| timeline | whole commits whose commit row is between the watermark and `MIN_ACTIVE_ROWVERSION()` | just below that bound |

## Results from one run

8 writers and 6 consumers, 20 seconds of load plus the consumers' final catch-up pulls, on SQL Server 2022 Developer CU28 (16.0.4325.4) on a desktop PC:

```
Writers:  63622 commits, 7061 rolled back, 165643 new trips, 41630 late arrivals, 123863 completions, 49642 fare adjustments, 32996 deletes
Errors: 0   Deadlock retries: 0
Source: 174277 live trips in 1550 city-day groups, 0 lost or wrong

Consumer              Pulls  Changes  Missed  Phantom  Torn  Totals off  Groups/pull
naive-rc                 25   290994     715        0     0         177          423
naive-snapshot           26   303473      30        0     0          24          484
minactive-rc             24   289406       0        0     3           0          439
minactive-snapshot       26   301114       1        0     6           1          466
timeline-rc              22   291009       0        0     0           0          476
timeline-snapshot        24   287900       2        0     0           2          429

PASS (the timeline consumer under READ COMMITTED must be clean)
```

Over nine runs on CU28 the pattern held: naive under READ COMMITTED missed 251 to 2,450 trips, naive under SNAPSHOT 13 to 128, minactive tore 1 to 40 commits, and both consumers under READ COMMITTED that use the bound never missed a trip. Nine earlier runs on RTM showed the same pattern.

- **Missed:** trips whose final state never reached the consumer.
- **Phantom:** changes from batches that rolled back. Each writer records every commit it makes, so every change a consumer receives is checked exactly.
- **Torn:** commits that reached the consumer in pieces, over more than one pull.
- **Totals off:** city-day groups where the consumer's totals differ from a full recompute over the source.

## How it maps to SQL Server

- **`rowversion` is the change counter.** Every insert and update stamps the row with the next database-wide value, so "what changed since X" is a range query.
- **`MIN_ACTIVE_ROWVERSION()` is the upper bound.** It's the lowest rowversion still held by an open transaction, so everything below it should be finished (see below for when it wasn't). `@@DBTS`, the highest value handed out, isn't safe: a transaction can hold a lower value and commit later.
- **The bound is read before the first table read.** Under SNAPSHOT the snapshot starts at the first read, not at the start of the transaction (checked while building this), so everything below the bound should already be committed when the snapshot begins.
- **The commit row is the timeline.** Writing it last in the batch's transaction means a pull either sees a whole commit or none of it, and a rolled-back batch leaves nothing behind, like Hudi's commit file.
- **Applying a pull is one transaction.** The mirror, the recomputed groups and the new watermark commit together, so a crash can't skip or double-apply a pull.

## What I learned

- **READ COMMITTED isn't a point in time, and that lost far more than commit order did.** The naive pull under READ COMMITTED scans `Trips` in key order (the plan is a clustered index scan). A trip that changes behind the scan, while a newer change lands ahead of it, gets skipped for good: the watermark jumps past it. The misses follow scan order. In one run the writer whose trips are scanned first lost 348 and the one scanned last lost none. Forcing the `RowVer` index stopped the misses, but then the pull waited on every row still being written and chased the writers: 3 pulls in an 8-second run, counting the catch-up pulls at the end, and deadlocks with the writers.
- **Commits finish out of order.** Under SNAPSHOT the naive pull doesn't wait, so a batch that started first and committed last is skipped. This is the case `MIN_ACTIVE_ROWVERSION()` exists for.
- **`MIN_ACTIVE_ROWVERSION()` on its own tears commits.** Bounding the row range stopped the out-of-order misses, but 1 to 40 commits per run arrived in two pieces. An older batch still in flight sat between one commit's rows, so half of the commit was under the bound and half above it. Downstream, that's a state the source never had. Pulling whole commits from the timeline fixed it: no torn commits in any run.
- **Under SNAPSHOT, `MIN_ACTIVE_ROWVERSION()` wasn't a hard fence, on RTM or on CU28.** Both consumers that use it sometimes lost every row of one commit. I first saw it on SQL Server 2022 RTM, then updated to CU28 and ran everything again. On CU28, one of nine demo runs lost trips in both of them (2 for timeline, 1 for minactive). With only those two consumers running, the timeline consumer lost trips in 2 of 10 runs and the minactive one in 3. Logging every pull (on RTM) showed the lost rows were below that pull's bound but not in its snapshot. In every minactive loss I logged, the transaction wrote its commit row after the bound was taken, so the bound sat above rows of a transaction that was still open. The two timeline losses I logged were commits that had just finished writing. The [docs](https://learn.microsoft.com/en-us/sql/t-sql/functions/min-active-rowversion-transact-sql) say the function covers uncommitted transactions and isn't affected by isolation level, and it held in single-transaction tests. Under this load it sometimes didn't. Under locking READ COMMITTED it never lost a row in any run, because the pull waits on the open transaction's locks and reads its rows once they commit. So the design ships with the timeline pull under READ COMMITTED.
- **Late data limits the savings.** Each pull recomputed about 200 to 850 of the 1,550 city-day groups, because late arrivals land anywhere in the last 30 days. Still less than recomputing everything, but not the tiny slice you'd guess.

## Where this is easier than Uber's

Everything is in one database, so a consumer reads, applies and moves its watermark in one transaction. Across systems you need the watermark stored with the output and idempotent writes. SQL Server updates rows in place, the closest thing to Hudi's copy-on-write. There's no merge-on-read, no compaction, and no cleaning, so a consumer can be any distance behind. Hudi can only serve changes as far back as it keeps old file versions. At real scale I'd also purge old tombstones on a retention window, partition `Trips` by date, and look hard at Change Tracking or CDC, SQL Server's built-in change feeds. I didn't test them here.

## Run it

Needs Python 3.11+, the ODBC Driver 18 for SQL Server, and SQL Server 2016 or later.

```
pip install -e .[test]
python demo.py
python -m pytest
```

It connects to `localhost` with Windows authentication by default. To use another server, set `REBUILD_SQL_CONN` to an ODBC connection string without a database, for example:

```
REBUILD_SQL_CONN="DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost,1433;UID=sa;PWD=<your password>;TrustServerCertificate=yes"
```

`demo.py` creates (and replaces) a database called `RebuildIncrementalProcessing`, and the tests use `RebuildIncrementalProcessing_Test`.

## Layout

- `sql/schema.sql`: tables, the commit sequence, the write and pull procedures, the full-recompute view
- `incremental/writer.py`: one batch, one transaction, one commit
- `incremental/consumer.py`: one pull, applied downstream in one transaction
- `incremental/load.py`: the writer and consumer threads, and the checks at the end
- `tests/`: one test per behavior, including each way a pull can go wrong, plus a short run under load
