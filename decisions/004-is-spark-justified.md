# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

The normal 10-minute capture delivered 15,639 data rows (~26 events/s). Expected 1-year tripling brings normal traffic to ~78 events/s, and a flash sale on top of tripled traffic reaches ~156 events/s. The pipeline must keep landed-to-queryable latency under 30 seconds on ordinary pinned hardware (2 CPUs, 4 GB RAM for Spark; Postgres 16 on local hardware) with zero double-counting.

## Decision

**No — Spark is NOT justified at Kloud Kart's current (~26 events/s), tripled (~78/s), or 6x flash-sale (~156/s) volume.** In this architecture, Spark is acting as a heavyweight file watcher with a checkpoint: `process_stream_batch` calls `.collect()` onto the driver and parses every row in single-process Python, so Spark's distributed engine is unused (and extra Spark workers would not speed up parsing or database writes). A single continuous Python file watcher executing the exact same idempotent PostgreSQL transaction is the right-sized production choice until sustained volume crosses **~2,000 events/s** (our measured breaking-point boundary between `2,000/s` and `4,000/s`) or Kloud Kart adopts a partitioned message queue.

## Method

- Host: 11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz, 31.7 GB RAM
- Spark container: 2 CPUs, 4 GB RAM (`SPARK_DRIVER_MEMORY=2g`), named Docker volumes (`spark_landing_v3`, `spark_checkpoints_v3`), `--trigger-seconds 1 --max-files-per-trigger 20`
- Queryable time measured via PostgreSQL `clock_timestamp()` at the end of the write transaction (`processed_batches.queryable_at`), after parsing and all table writes.
- Evidence: `results/20261218_normal_clockts.txt` and `results/20261218_stepped_load_clockts.txt`.

## Alternatives considered

### Alternative A: Poll the folder every 60 seconds

- **How it would work:** A cron or minute-loop script parses landed CSVs and executes the same PostgreSQL staging + `ON CONFLICT` transaction.
- **Why it is attractive:** Simplest possible deployment and minimal RAM.
- **Why rejected:** A 60-second poll guarantees 30–60+ second worst-case latency, breaking the 30-second freshness SLA even when idle.

### Alternative B: Continuous Python file watcher (1–2s loop) — **Recommended simpler design**

- **How it would work:** A small Python daemon watches `landing/`, records processed file names/run state in PostgreSQL, and runs the exact same single-transaction `psycopg COPY` + `ON CONFLICT` SQL.
- **Why it is attractive:** At 26–156 events/s (and even 500/s, where PostgreSQL used only `5.46%` CPU / `36.3 MiB` RAM), a plain Python watcher would need an **estimated ~50–100 MiB RAM, not measured** (roughly 80–85% less than Spark's measured `507–761 MiB` JVM/Py4J footprint) and starts in <1s instead of ~12s.
- **Why not used in this lab:** The lab brief required building and measuring the Spark Structured Streaming pipeline first; we did not build and benchmark a standalone Python watcher head-to-head.

### Alternative C: Spark Structured Streaming (as implemented)

- **How it would work:** `readStream` with checkpointing, `foreachBatch` `collect()` to Python, and `psycopg` transaction.
- **Why it is attractive:** Built-in file-listing checkpointing (survives crash recovery out of the box) and low-second latency up to 2,000 events/s.
- **Why rejected on sizing grounds:** Uses ~507–761 MiB RAM and ~12s JVM startup to do single-driver Python parsing at ~26–156/s (<6% of 2 CPUs).

## Results (with `clock_timestamp()` at end of PostgreSQL transaction)

| Scenario | Requested rate | Achieved rate | Median (p50) | p95 | Worst | Spark CPU / Mem | Postgres CPU / Mem | Target (<30s) met? |
|---|---:|---:|---:|---:|---:|---|---|---|
| Normal (1x, 1 file/trigger) | ~26/s | ~26/s | 0.849 s | 9.574 s | 10.017 s | — | — | Yes |
| Step 1 (near 1x) | 30/s | 30/s | 1.729 s | 5.800 s | 6.755 s | 4.86% / 507.3 MiB | 0.01% / 32.5 MiB | Yes |
| Step 2 (3x growth) | 78/s | 78/s | 1.642 s | 7.003 s | 7.851 s | 3.97% / 539.4 MiB | 0.04% / 32.9 MiB | Yes |
| Step 3 (6x = 3x + flash) | 156/s | 156/s | 1.345 s | 5.062 s | 6.871 s | 5.15% / 760.9 MiB | 0.04% / 33.3 MiB | Yes |
| Step 4 | 500/s | 500/s | 2.196 s | 6.960 s | 8.134 s | 7.27% / 611.0 MiB | 5.46% / 36.3 MiB | Yes |
| Step 5 | 1,000/s | 1,000/s | 3.785 s | 6.935 s | 7.372 s | 10.70% / 611.2 MiB | 5.57% / 39.9 MiB | Yes |
| Step 6 | 2,000/s | 2,000/s | 7.234 s | 10.993 s | 11.343 s | 41.05% / 546.0 MiB | 4.73% / 44.3 MiB | Yes |
| Step 7 (breaking point) | 4,000/s | 4,000/s | 25.566 s | 45.945 s | 48.827 s | 36.18% / 706.7 MiB | 4.25% / 48.5 MiB | **No** |

All steps through **2,000 events/s** reconciled cleanly and stayed under 30s (`11.343s` worst). Freshness broke at **4,000 events/s** (`48.827s` worst, `25.566s` median) because `--max-files-per-trigger 20` plus single-driver Python parsing/DB staging capped sustained drain throughput around ~2,000–2,500 events/s.

## Verdict and flip volume

- **Verdict:** **Not justified** for Kloud Kart's volume (~26/s today, ~78/s in a year, ~156/s flash peak). Spark here is just a file watcher with a checkpoint; a continuous Python watcher delivers the same SQL idempotency with an estimated ~80–85% less RAM and instant startup.
- **Flip point (this implementation's measured ceiling, ~2,000 events/s; the volume at which Spark itself starts to pay off is not measured, because parsing runs on the driver):**
  - **Below ~2,000 events/s:** Use a lightweight Python watcher. Our measurements show the current single-driver job stays at only `4–11%` Spark CPU up to `1,000/s` and `41%` CPU at `2,000/s` (`11.343s` worst), proving single-process parsing + PostgreSQL commits easily clear the 30s SLA well past Kloud Kart's `156/s` 6x peak without needing Spark.
  - **Above ~2,000–4,000 events/s (where single-process parsing/file-batching hits the 30s ceiling at `48.827s` worst), or when adopting a partitioned message queue:** Switch to a distributed engine—*provided* the job is rewritten to parse inside executors (`mapPartitions`) rather than `collect()` on the driver, so multi-worker parallelism actually scales.

## Consequences

- **What this buys:** An honest sizing answer backed by pinned hardware measurements and a clear path to simplify production operations.
- **What this costs:** Keeping the current Spark trial running uses ~500–760 MiB RAM and requires checkpoint operations (Drill 2 switch-over).
- **What it costs the client if I am wrong:** Keeping Spark pays ~500 MiB RAM and operational complexity for unused scale; switching to a Python watcher too carelessly without writing atomic file-tracking state risks skipped or replayed files after a crash.

## What this survives

Measured and reconciled from 26/s through 4,000/s on 2 CPUs / 4 GB (`RECONCILIATION OK` on all steps; 30s SLA met through 2,000/s and breached at 4,000/s).
