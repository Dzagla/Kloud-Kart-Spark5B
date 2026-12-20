# Post-mortem: Drill 2 — Checkpoint-breaking scoreboard change & batch-ID collision fix

**Incident Date:** 2026-12-18  
**Severity:** Critical silent-skip bug caught in pre-fix reproduction; fixed and verified in switch-over  
**Evidence:** [results/drills/20261218_drill2_bug_repro.txt](results/drills/20261218_drill2_bug_repro.txt), [results/drills/20261218_drill2_switchover_proof.txt](results/drills/20261218_drill2_switchover_proof.txt)

## Timeline (UTC, 2026-12-18)

| Timestamp | Event |
|---|---|
| `2026-12-18T08:13:34Z` | **Reproduction:** Tested switching to a new checkpoint (`drill2_test`) with `processed_batches` keyed on `batch_id` alone |
| `2026-12-18T08:14:35Z` | New checkpoint reset Spark `batch_id` to `0`; `ON CONFLICT (batch_id) DO NOTHING` collided with pre-switch `batch_id=0` and silently skipped new files (`raw_events_in_db=95` vs. `374` distinct keys, `RECONCILIATION FAILED`) |
| `2026-12-18T08:25:00Z` | **Fix applied:** Changed `processed_batches` PK to `(run_id, batch_id)` backed by `.kloudkart_run_id` in each checkpoint directory |
| `2026-12-18T08:43:49Z` | **Switch-over verification:** Baseline `run_id=6ce228ff554b` (`12` batches, `2,985` raw events, `79` scoreboard rows) |
| `2026-12-18T08:43:52Z` | Preserved old checkpoint to `drill2_old_backup/` and ran `migrate-scoreboard` (`DRILL2 MIGRATION OK`, `2,985` events) |
| `2026-12-18T08:44:18Z` | Started stream on new checkpoint (`drill2_new`, `run_id=2833c77e4bc0`) and landed 5 brand-new files (`events_000044`–`000048`) |
| `2026-12-18T08:44:45Z` | New checkpoint replayed old files (`batches 0–8`, `inserted=0`), ingested the 5 new files in `batch 9` (`inserted=397`), and `reconcile` returned `RECONCILIATION OK` (`3,382` raw events = `3,382` scoreboard events, revenue `179,584.70`) |

## Detection

- **How detected:** Testing new file ingestion after checkpoint switch-over followed by `pipeline.py reconcile`.
- **Detection time:** Immediate (`reconcile` exited `1` on `raw_events_in_db=95 != distinct_keys=374`).

## Impact on Nana's numbers

- **Before fix:** New batches after a checkpoint reset were silently dropped whenever `batch_id <= old_max_batch_id`.
- **After fix:** Zero dropped events and zero double-counting across switch-over (`2,985 + 397 = 3,382` exact match). Note: `quarantine` rose from `88` to `183` during replay of the 41 pre-switch files because `quarantine` is append-only (documented in [decisions/002-duplicate-safety.md](decisions/002-duplicate-safety.md)).

## Follow-up actions

| Action | Owner | Target Date |
|---|---|---|
| Key `processed_batches` on `(run_id, batch_id)` per checkpoint directory | Streaming engineer | 2026-12-18 (Done) |
| Add post-switch new-file ingestion + `reconcile` to Drill 2 runbook steps | Streaming engineer | 2026-12-18 (Done) |
