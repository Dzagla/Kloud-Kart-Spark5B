# Post-mortem: Drill 1 — Mid-batch container kill during burst

**Incident Date:** 2026-12-18  
**Severity:** High availability interruption; zero data loss and zero double-counting  
**Evidence:** [results/drills/20261218_drill1_real_kill.txt](results/drills/20261218_drill1_real_kill.txt)

## Timeline (UTC, 2026-12-18)

| Timestamp | Event |
|---|---|
| `2026-12-18T08:42:06Z` | Clean Drill 1 setup started (`spark_landing_v3`, `spark_checkpoints_v3`, `2 CPUs / 4 GB`) |
| `2026-12-18T08:42:35Z` | Live stream started (`run_id=6ce228ff554b`, 1s trigger, 2 files/trigger) and 200/s burst began |
| `2026-12-18T08:42:48Z` | Pre-kill snapshot: 6 batches (`batch_id` 0–5) committed, `955` raw events, `955` scoreboard events; batch 6 finished and Spark began falling behind (`1440 ms` trigger spend) |
| `2026-12-18T08:42:49Z` | **Fault injected:** `docker compose kill spark` sent `SIGKILL` to the Spark container mid-burst |
| `2026-12-18T08:42:50Z` | Immediate post-kill DB check: `9` batches (`batch_id` 0–8) committed, `1,310` raw events, `1,310` scoreboard events (`batches` 0–8 also present in `checkpoints/offsets/` and `checkpoints/commits/`) |
| `2026-12-18T08:42:55Z` | `docker compose up -d spark` restarted the container; preserved checkpoint verified (`run_id=6ce228ff554b`, offsets `0..8`, commits `0..8`) |
| `2026-12-18T08:43:00Z` | Stream recovered on the **same checkpoint** (`maxFilesPerTrigger=10`) to drain the remaining 25+ queued files (`41` total landed before kill) |
| `2026-12-18T08:43:15Z` | Recovery finished draining batches `9–11`; `reconcile` returned `RECONCILIATION OK` (`2,985` distinct feed keys = `2,985` raw events = `2,985` scoreboard events; `88` quarantined) |

## Detection

- **How detected:** Immediate container exit observed via `docker compose ps` during the kill test. Under unattended operation, `pipeline.py alert --interval-seconds 10` detects a stalled or stopped stream once pending files age past the `30s` freshness threshold—giving a worst-case automated detection time of **~40 seconds** (`30s` threshold + `10s` polling interval).
- **Detection time:** ~1 second in the drill (or up to ~40 seconds under unattended 10s polling).
- **Time to recover:** ~26 seconds from `SIGKILL` (`08:42:49Z`) to full backlog reconciliation (`08:43:15Z`).

## What was actually in flight when killed

- Immediately before `docker compose kill spark`, the pre-kill SQL query showed batches `0–5` (`955` rows). During the ~1s between that query and `SIGKILL` (`08:42:49Z`), Spark completed and committed batches `6–8` (`+355` rows -> `1,310` total) and wrote both `offsets/6..8` and `commits/6..8`.
- Thus, the `SIGKILL` landed **between committed batch 8 and unstarted batch 9**, not mid-transaction (all 9 batches in `processed_batches` matched `offsets/0..8` and `commits/0..8` on disk). Note: proving mid-transaction rollback specifically would require killing Spark mid-write on a larger batch and observing an `offsets/N` entry with no `commits/N` and no `processed_batches` row.
- Files `17–41` (already written to `/opt/kloudkart/landing` before the kill) were waiting in the queue with no offset recorded yet. On restart with the preserved checkpoint, Spark resumed from `commits/8` and ingested the remaining files as batches `9–11` under the same `run_id=6ce228ff554b`, reconciling to `2,985` raw and scoreboard events with zero loss and zero duplicates.

## Impact on Nana's numbers

- **Raw events & scoreboard counts:** Zero rows lost and zero rows double-counted (`2,985 == 2,985`).
- **Freshness impact:** ~26 seconds of ingestion pause during container restart and backlog drain; no persistent breach once recovered.

## Contributing factors

- Spark runs inside a single container (`2 CPUs / 4 GB`), so a container kill halts both stream processing and any in-container generator.
- An earlier 2026-12-15 attempt showed that starting a second stream without a lock causes `ConcurrentModificationException`; adding `<checkpoint_dir>/.stream.lock` (`fcntl.flock`) now prevents accidental concurrent starts while auto-releasing on `SIGKILL`.

## What went well

- Single-transaction PostgreSQL commits kept `processed_batches`, `raw_events`, `scoreboard`, and `quarantine` atomic.
- Same-checkpoint recovery reused `run_id=6ce228ff554b` and drained the remaining 25 files cleanly without touching `checkpoints/`.
- `reconcile` verified exact equality across feed, `raw_events`, and `scoreboard`.

## Follow-up actions

| Action | Owner | Target Date |
|---|---|---|
| Enforce `.stream.lock` (`fcntl.flock`) check before `SparkSession` startup to block concurrent streams | Streaming engineer | 2026-12-18 (Done) |
| Run `pipeline.py alert --interval-seconds 10` from an external host scheduler (systemd/cron) rather than inside the Spark container (currently still runs inside `spark`) | Operations lead | 2026-12-22 (Open; production follow-up, not implemented or verified in this lab) |
| Archive processed landing CSVs older than 24h to keep directory listings bounded | Operations lead | 2026-12-24 |
