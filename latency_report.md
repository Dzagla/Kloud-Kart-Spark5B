# Landed-to-queryable latency report

## Target

Every landed file's rows must be queryable in PostgreSQL within 30 seconds.

## Method

- Host CPU: 11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz
- Host RAM: 31.7 GB
- Spark container: 2 CPUs, 4 GB memory, 2 GB driver memory (`kloudkart-spark:4.1.3`)
- PostgreSQL container: `postgres:16` (`shared_buffers=256MB`)
- Original setup (before): Windows Docker Desktop bind mounts (`./landing`, `./checkpoints`), 5-second trigger, 1 file/trigger (live) or 10 files/trigger (backlog)
- Improved setup (after): Docker named volumes (`spark_landing_v3`, `spark_checkpoints_v3`), 1-second trigger, 1 file/trigger (normal) and 20 files/trigger (isolated stepped load tests)
- Landed time: CSV file modification time (`mtime`, UTC)
- Queryable time: PostgreSQL `clock_timestamp()` recorded by the final `UPDATE processed_batches` statement inside the write transaction **after** Python parsing, `COPY staging_raw`, `raw_events` upsert, `scoreboard` upsert, and `quarantine` copy (immediately before `COMMIT`). (Earlier 2026-12-15/17 runs captured `queryable_at` in Python before parsing/commit, which understated latency at high load; all tables below reflect the corrected `clock_timestamp()` runs.)
- Alert verification: `pipeline.py alert --warning-seconds 20 --threshold-seconds 30 --idle-clear-seconds 60 --smtp-host mailpit --smtp-port 1025` checks `max(recent_batch_lag, oldest_unprocessed_file_age)` so both slow batches and stopped jobs fire once on transition and clear cleanly.

## Results

### Normal and baseline scenarios

| Scenario | Runs | Median (p50) | p95 | Worst | Machine / storage | Target met? |
|---|---:|---:|---:|---:|---|---|
| Clean live normal run (before) | 1 | 30.430 s | 48.101 s | 49.076 s | Bind mounts, 5s trigger, 2 CPU / 4 GB | No |
| Combined stepped-load run (before) | 1 | 73.619 s | 193.998 s | 206.017 s | Bind mounts, 5s trigger, 2 CPU / 4 GB | No |
| Named-volume 1s-trigger normal run (after, `clock_timestamp()`) | 1 | 0.849 s | 9.574 s | 10.017 s | Named volumes, 1s trigger, 2 CPU / 4 GB | Yes |

### Isolated stepped load tests (named volumes, 1s trigger, 20 files/trigger, 2 CPUs / 4 GB)

Evidence: `results/20261218_normal_clockts.txt` and `results/20261218_stepped_load_clockts.txt`. Each step ran for 30s in an isolated clean volume and database, followed by a drain window until `RECONCILIATION OK`.

| Requested rate | Achieved rate | Median (p50) | p95 | Worst | Spark CPU / Mem | Postgres CPU / Mem | Target met? |
|---:|---:|---:|---:|---:|---|---|---|
| 30/s (~1x normal) | 30/s | 1.729 s | 5.800 s | 6.755 s | 4.86% / 507.3 MiB | 0.01% / 32.5 MiB | Yes |
| 78/s (3x growth) | 78/s | 1.642 s | 7.003 s | 7.851 s | 3.97% / 539.4 MiB | 0.04% / 32.9 MiB | Yes |
| 156/s (6x = 3x + flash sale) | 156/s | 1.345 s | 5.062 s | 6.871 s | 5.15% / 760.9 MiB | 0.04% / 33.3 MiB | Yes |
| 500/s | 500/s | 2.196 s | 6.960 s | 8.134 s | 7.27% / 611.0 MiB | 5.46% / 36.3 MiB | Yes |
| 1,000/s | 1,000/s | 3.785 s | 6.935 s | 7.372 s | 10.70% / 611.2 MiB | 5.57% / 39.9 MiB | Yes |
| 2,000/s | 2,000/s | 7.234 s | 10.993 s | 11.343 s | 41.05% / 546.0 MiB | 4.73% / 44.3 MiB | Yes |
| 4,000/s (breaking point) | 4,000/s | 25.566 s | 45.945 s | 48.827 s | 36.18% / 706.7 MiB | 4.25% / 48.5 MiB | **No** |

Every step from 30/s through 4,000/s completed `RECONCILIATION OK` (`115,796` distinct keys ingested at 4,000/s). Freshness stayed comfortably under 30s through **2,000 events/s** (`11.343s` worst) and broke at **4,000 events/s** (`25.566s` median, `45.945s` p95, `48.827s` worst).

### Freshness alert fire and clear proof

Evidence: `results/20261218_alert_fire_clear.txt` (Mailpit UI/API confirmed 2 delivered emails):

- `2026-12-18T09:40:18Z`: **WARNING** — `landed_to_queryable=22.873s` (`pending_files=4`, `warning=20.0s`) -> logged warning, no email fired.
- `2026-12-18T09:40:30Z`: **FIRING** — `landed_to_queryable=35.575s` (`pending_files=4`, `threshold=30.0s`) -> `[FIRING]` email sent to `ops-oncall@kloudkart.local`.
- `2026-12-18T09:40:37Z`: **BREACH (suppressed)** — `landed_to_queryable=42.313s` -> no duplicate email sent.
- `2026-12-18T09:40:59Z`: **CLEAR** — `landed_to_queryable=0.658s` (`pending_files=0`) -> `[CLEAR]` email sent and reconciliation returned `RECONCILIATION OK` (`339` raw events, `10` quarantined).

## Before / after

| Query / stage | Before (bind mount, 5s trigger) | After (named volume, 1s trigger, `clock_timestamp()`) | Change |
|---|---:|---:|---|
| Clean normal median | 30.430 s | 0.849 s | -29.581 s (target met) |
| Clean normal worst | 49.076 s | 10.017 s | -39.059 s (target met) |
| Stepped load (up to 2,000/s) | 73.619 s median (combined) | 7.234 s median / 11.343 s worst | Target met through 2,000/s; breaks at 4,000/s |

## Caveats

- Windows Docker Desktop bind-mount folder listing was the main bottleneck in the original 5-second-trigger run; named volumes eliminated host-mount listing overhead.
- All stepped-load tests ran inside the Spark container alongside the stream (`2 CPUs / 4 GB`), sharing container resources; the generator still hit its full requested rate up to 4,000 events/s.
- Because `clock_timestamp()` executes as the last SQL statement right before `COMMIT`, it excludes only the sub-millisecond `COMMIT` fsync; it includes all Python CSV parsing, `COPY`, `raw_events` upsert, `scoreboard` upsert, and `quarantine` copy time.
