# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Data Engineering

## Context

The normal 10-minute capture delivered 15,639 data rows (~26 events/s). Expected 1-year tripling brings normal traffic to ~78 events/s, and a flash sale on top of tripled traffic reaches ~156 events/s. The pipeline must keep landed-to-queryable latency under 30 seconds on ordinary pinned hardware (2 CPUs, 4 GB RAM for Spark; Postgres 16 on local hardware) with zero double-counting.

## Decision

Spark is **not justified on raw throughput grounds** at today's ~26 events/s, at 3x growth (~78/s), or even at 6x flash-sale peak (~156/s); a lightweight continuous Python file watcher writing the exact same idempotent PostgreSQL transaction would handle those volumes with far less memory (~50 MB vs. ~550–715 MB) and sub-second startup. However, retaining Spark Structured Streaming is **operationally justified for this lab/trial** only if Kloud Kart wants built-in checkpointing and minimal rework for a future Kafka swap, while acknowledging it is oversized capacity until sustained traffic approaches ~1,500–2,000+ events/s.

## Method

- Host: 11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz, 31.7 GB RAM
- Spark container: 2 CPUs, 4 GB RAM (`SPARK_DRIVER_MEMORY=2g`), named Docker volumes (`spark_landing_v3`, `spark_checkpoints_v3`), `--trigger-seconds 1 --max-files-per-trigger 20`
- Isolated 30-second stepped load runs (`results/20261217_stepped_load_tests.txt` and `results/20261217_stepped_load_tests_high.txt`), each starting from an empty folder, checkpoint, and database.

## Alternatives considered

### Alternative A: Poll the folder every 60 seconds

- **How it would work:** A cron or minute-loop script parses landed CSVs and executes the same PostgreSQL staging + `ON CONFLICT` transaction.
- **Why it is attractive:** Simplest possible deployment and minimal RAM.
- **Why rejected:** A 60-second poll guarantees 30–60+ second worst-case latency, breaking the 30-second freshness SLA even when idle.

### Alternative B: Continuous Python file-watcher / micro-poller (every 1–2s)

- **How it would work:** A small Python daemon watches `landing/`, tracks processed file offsets in a local state table/file, and runs the same single-transaction `psycopg COPY` + `ON CONFLICT` SQL.
- **Why it is attractive:** At 26–156 events/s (1–3 files/s), PostgreSQL commit time (`< 50 ms`) and Python CSV parsing easily stay under 2 seconds on < 100 MB RAM, with no JVM cold-start (which cost Spark ~10–12s on startup).
- **Why rejected for this trial (not tested head-to-head):** We did not implement and benchmark a standalone Python watcher across the stepped rates, so its exact backlog-listing and crash-recovery edge cases are unmeasured; additionally, it would require re-implementing file-offset state management and rewriting the ingestion layer if Kloud Kart later moves to a message queue.

### Alternative C: Spark Structured Streaming (current)

- **How it would work:** Structured Streaming `readStream` with checkpointing, `foreachBatch` `psycopg` transaction, and built-in Kafka source compatibility.
- **Why it is attractive:** Proven crash-recovery checkpointing (Drill 1), clean queue-swap path, and sub-11s worst-case latency all the way up to 2,000 events/s.
- **Why costly:** Runs a ~550–715 MB JVM/Python process with ~12s cold startup just to process ~26 events/s (< 2% CPU).

## Results

| Scenario | Requested rate | Achieved rate | Median (p50) | p95 | Worst | Spark CPU / Mem | Target (<30s) met? |
|---|---:|---:|---:|---:|---:|---|---|
| Normal (1x, 1 file/trigger) | ~26/s | ~26/s | 1.278 s | 10.625 s | 12.436 s | — | Yes |
| Step 1 (near 1x) | 30/s | 30/s | 0.882 s | 2.487 s | 3.518 s | 1.95% / 508.2 MiB | Yes |
| Step 2 (3x growth) | 78/s | 78/s | 0.845 s | 4.169 s | 8.446 s | 1.77% / 553.3 MiB | Yes |
| Step 3 (6x = 3x + flash) | 156/s | 156/s | 0.910 s | 3.023 s | 5.296 s | 11.40% / 574.6 MiB | Yes |
| Step 4 | 500/s | 500/s | 1.185 s | 4.620 s | 5.752 s | 46.33% / 563.1 MiB | Yes |
| Step 5 | 1,000/s | 1,000/s | 1.690 s | 4.737 s | 5.036 s | 44.86% / 713.5 MiB | Yes |
| Step 6 | 2,000/s | 2,000/s | 6.573 s | 10.367 s | 10.716 s | 136.98% / 648.3 MiB | Yes |
| Step 7 (breaking point) | 4,000/s | 4,000/s | 29.855 s | 48.221 s | 50.217 s | 99.78% / 554.6 MiB | **No** |
| Step 8 | 8,000/s | 8,000/s | 34.802 s | 60.282 s | 63.088 s | 81.88% / 692.5 MiB | **No** |

All steps from 30/s through 2,000/s passed `RECONCILIATION OK` and stayed well under 30 seconds. Freshness broke between **2,000 and 4,000 events/s** (`4,000/s` reached `29.855s` median and `50.217s` worst as `--max-files-per-trigger 20` capped Spark's drain throughput near ~1,500–2,000 events/s).

## Consequences

- **What this buys:** Headroom to **~2,000 events/s** (77x today's traffic, 12.8x the 3x+flash peak) on 2 CPUs / 4 GB, proven crash recovery, and a low-friction future swap to Kafka.
- **What this costs:** ~550–715 MB resident RAM, ~12s startup lag, and Spark checkpoint operations for a workload that only uses ~2–11% of 2 CPUs at 1x–6x.
- **What it costs the client if I am wrong:** Keeping Spark when a simpler loader would suffice wastes ~500 MB RAM and operator complexity; conversely, dropping Spark too early without building rock-solid file-offset state in a Python watcher risks duplicate or skipped files after a crash or queue migration.
- **When the answer flips:**
  - **Toward a simpler Python watcher:** If Kloud Kart stays on file drops under **200–300 events/s** with no plan to adopt a message queue, a single-container Python watcher is cheaper and simpler.
  - **Toward Spark (or multi-worker Spark):** Above **~1,000 events/s** (where single-process parsing/DB staging starts saturating 1 CPU core, as seen at 45% of 2 CPUs at 1,000/s and 137% at 2,000/s) or as soon as Kloud Kart adopts a partitioned message queue.

## What this survives

Measured and reconciled through 2,000 events/s within the 30-second SLA on 2 CPUs / 4 GB; breaks between 2,000 and 4,000 events/s under `maxFilesPerTrigger=20`.
