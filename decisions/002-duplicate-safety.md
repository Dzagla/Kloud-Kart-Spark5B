# ADR-002: Duplicate safety for raw events and scoreboard counts

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

A whole-afternoon re-upload creates new file names containing the same shopper events. Spark `foreachBatch` is also at-least-once. In addition, when a checkpoint-breaking change (Drill 2) starts a new Spark checkpoint directory, Spark resets `batch_id` back to `0`—which collides with old `processed_batches.batch_id` rows if `batch_id` alone is the primary key (reproduced in `results/drills/20261218_drill2_bug_repro.txt`).

## Decision

Use `event_id` as the stable business primary key on `raw_events`, and `(run_id, batch_id)` as the primary key on `processed_batches`, where `run_id` is a persistent UUID stored in `<checkpoint_dir>/.kloudkart_run_id`. The raw insert uses `ON CONFLICT (event_id) DO NOTHING RETURNING`; the `scoreboard` updates only from those returned rows.

## Alternatives considered

### Alternative A: File name as deduplication key

- **How it would work:** Ignore or claim source file names.
- **Why it is attractive:** Re-uploaded files have new names, so old names are not seen.
- **Why rejected:** It cannot detect duplicate event rows inside a replayed file set.

### Alternative B: `batch_id` alone on `processed_batches` + `event_id` on `raw_events`

- **How it would work:** Claim `batch_id` globally and enforce `event_id` on `raw_events`.
- **Why it is attractive:** Works across restarts of the *same* checkpoint.
- **Why rejected:** Switching to a new checkpoint resets Spark `batch_id` to `0`, causing `ON CONFLICT (batch_id) DO NOTHING` to silently drop new batches (`results/drills/20261218_drill2_bug_repro.txt`).

### Alternative C: `(run_id, batch_id)` per checkpoint + `event_id` on `raw_events`

- **How it would work:** Same-checkpoint restarts reuse the same `run_id` (blocking replayed Spark batches), while a new checkpoint generates a fresh `run_id` (`batch_id=0` never collides, and `raw_events` `ON CONFLICT` deduplicates any re-read files).
- **Why it is attractive:** Survives intra-file duplicates, re-uploads under new names, same-checkpoint restarts, and new-checkpoint switch-overs.
- **Why rejected:** Not rejected: this is the chosen design. Its costs are listed under Consequences.

## Consequences

- **What this buys:** A plain **yes** on re-upload safety for `raw_events` and `scoreboard` across replays, restarts, and checkpoint switch-overs (`results/drills/20261218_drill2_switchover_proof.txt`, `results/20261217_clean_e2e_proof.txt`).
- **What this costs:** `event_id` must remain unique and stable. Also, **`quarantine` is append-only and is NOT replay-safe**: re-uploading previously seen files re-inserts their malformed/late rows into `quarantine` (528 rows before replay and 6,084 after replay in `results/replay_before.txt` and `results/replay_after.txt`, respectively; 88 -> 183 rows across the Drill 2 switch-over). The brief requires duplicate-safety for raw events and the scoreboard only, so this is acceptable, and `quarantine_health` counts should be interpreted with replays in mind (or filtered with `DISTINCT (source_file, raw_text)` when auditing).
- **What it costs the client if I am wrong:** Missing or double-counted shopper events.
- **What would make me revisit this:** Evidence that `event_id` is regenerated across replays, or a requirement to make `quarantine` deduplicated as well.

## What this survives

It survives duplicate rows inside a file, a replay under new file names, an at-least-once Spark batch replay, and a Drill 2 checkpoint switch-over.
