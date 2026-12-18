# Post-mortem: Reconciliation backlog incident

**Severity:** High data freshness impact; no confirmed loss

## Timeline

| Time | Event |
|---|---|
| 10:14 | A 10-minute capture created 200 backlog files |
| 10:54 | The initial stream restart encountered a column-name defect and stopped |
| 10:55 | The stream restart used file landing times and began processing |
| 11:30 | Reconciliation found 15,064 raw events and 266 scoreboard rows exactly matched |
| 11:30 | Freshness alert fired at 2874.924 seconds for the backlog |
| 11:31 | A 3-minute live feed started |
| 11:47 | Freshness alert cleared at 7.113 seconds |
| 11:48 | A replay of 130 files began |
| 11:50 | Replay processing and repeated reconciliation confirmed stable raw and scoreboard counts |
| 14:18 | Drill 1 baseline: 46,737 raw events, 237 scoreboard rows, 1,214 quarantined rows |
| 14:19 | A live Spark stream started with the existing checkpoint and began a one-minute burst |
| 14:19 | Spark exited on concurrent streaming checkpoint update at offset 68 |
| 14:20 | The stream was restarted from the existing checkpoint |
| 14:39 | A 2,000-events/s burst began for the stronger restart test |
| 14:40 | Spark exited on concurrent update while listing 1,070 files |
| 14:41 | The stream was restarted with the same checkpoint |
| 14:42 | Spark detected concurrent checkpoint update for micro-batch 88 and exited |
| 14:43 | Final reconciliation found 82,123 distinct feed keys, 82,123 raw events, and no scoreboard mismatch |
| 15:42 | Drill 2 baseline was 82,123 raw and scoreboard events |
| 15:42 | The old checkpoint was preserved and the old scoreboard was snapshotted |
| 15:42 | The scoreboard was rebuilt from raw history with purchase revenue |
| 15:43 | A new checkpoint started for the changed aggregation |
| 15:44 | Final reconciliation found 82,123 raw and scoreboard events with no mismatch |
| 15:56 | Cold restart stopped and started PostgreSQL and Spark; both became healthy |
| 15:56 | Cold-run reconciliation found 82,123 raw events and no scoreboard mismatch |
| 15:56 | Freshness alert remained in breach for the accumulated backlog |
| 15:57 | Stream restart command reached `Streaming started` and was stopped after startup validation |

## Detection

The batch logs showed a stream failure, and reconciliation plus the freshness alert detected stale data. Detection occurred at the first failed batch or alert check.

## What was in flight when Drill 1 died

When the streaming query exited mid-batch at offsets 68 and 88, Spark had already recorded the offset range in its checkpoint WAL (`checkpoints/offsets/`) or was mid-commit on the micro-batch. Inside `process_stream_batch`, PostgreSQL wraps the `processed_batches` claim, `raw_events` insert (`ON CONFLICT (event_id) DO NOTHING RETURNING`), `scoreboard` increment, and `quarantine` copy inside a single database transaction (`with conn.transaction():`). If the process died before `conn.commit()`, PostgreSQL rolled back the entire transaction—leaving `processed_batches` unclaimed and zero partial rows in `raw_events` or `scoreboard`. On restart from the preserved checkpoint, Spark replayed the uncommitted offset range cleanly; any already-committed batch was skipped immediately by `ON CONFLICT (batch_id) DO NOTHING`.

## Impact

- The raw table was not doubled by replay.
- The scoreboard stayed at 15,064 events across the replay proof.
- The backlog aged far beyond 30 seconds.
- No loss of raw events was found.
- At the time of final reconciled evidence, 82,123 raw and 82,123 scoreboard events matched exactly.
- The cold restart did not reset feed or database state.
- The 30-second target was missed in measured normal and stepped-load runs.

## Contributing factors

- A backlog from a development capture was not representative of a steady feed.
- The first stream implementation used the wrong text source column name.
- Per-file landing time was initially not passed into each row.
- Windows Docker folder listing became slower as the folder grew.
- Folder listing slowed at 625 and 1,070 files, repeatedly putting the stream behind its 5-second trigger.
- PostgreSQL transaction and checkpoint overhead became a backlog as micro-batches grew.

## What went well

- Transactions committed raw and scoreboard changes together.
- Reconciliation independently matched raw keys and scoreboards.
- The alert moved from breach to clear.
- Replay changed filenames without changing event primary keys.
- The same checkpoint recovered stream position after Drill 1; batch and event protections prevented count drift.
- Drill 2 preserved history and rebuilt the changed scoreboard from raw events.
- The 30-second alert distinguished backlog freshness from normal replay state.

## Follow-up actions

| Action | Owner |
|---|---|
| Keep a live checkpoint separate from development captures | Streaming developer |
| Archive landing files into smaller folders or a mounted volume | Operations |
| Add automated alert polling every 10 seconds | Operations |
| Run an uninterrupted load test with a clean checkpoint | Data engineering |
| Add a daily reconciliation report | Analytics owner |
| Remove or reduce the folder-growth listing cost before the 30-second target can be certified | Streaming developer |
| Benchmark the PostgreSQL write transaction separately from Spark | Data engineering |
| Test and tune a larger alert polling interval without repeated alert spam | Operations |
