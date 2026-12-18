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
- Queryable time: PostgreSQL transaction commit timestamp (`queryable_at`) recorded in `processed_batches` alongside raw and scoreboard writes
- Alert verification: `pipeline.py alert --threshold-seconds 30 --smtp-host mailpit --smtp-port 1025` checks `max(last_batch_latency, oldest_unprocessed_file_age)` so both slow batches and dead/stalled jobs alert once on transition and clear once recovered

## Results

### Normal and baseline scenarios

| Scenario | Runs | Median (p50) | p95 | Worst | Machine / storage | Target met? |
|---|---:|---:|---:|---:|---|---|
| Clean live normal run (before) | 1 | 30.430 s | 48.101 s | 49.076 s | Bind mounts, 5s trigger, 2 CPU / 4 GB | No |
| Combined stepped-load run (before) | 1 | 73.619 s | 193.998 s | 206.017 s | Bind mounts, 5s trigger, 2 CPU / 4 GB | No |
| Named-volume 1s-trigger normal run (after) | 1 | 1.278 s | 10.625 s | 12.436 s | Named volumes, 1s trigger, 2 CPU / 4 GB | Yes |

### Isolated stepped load tests (named volumes, 1s trigger, 20 files/trigger, 2 CPUs / 4 GB)

Evidence: `results/20261217_stepped_load_tests.txt` and `results/20261217_stepped_load_tests_high.txt`. Each step ran for 30s in an isolated clean volume and database, followed by a drain window (30s for 30–2000/s; 45s for 4000–8000/s).

| Requested rate | Achieved rate | Median (p50) | p95 | Worst | Spark CPU / Mem | Postgres CPU / Mem | Target met? |
|---:|---:|---:|---:|---:|---|---|---|
| 30/s (~1x normal) | 30/s | 0.882 s | 2.487 s | 3.518 s | 1.95% / 508.2 MiB | 0.02% / 31.6 MiB | Yes |
| 78/s (3x growth) | 78/s | 0.845 s | 4.169 s | 8.446 s | 1.77% / 553.3 MiB | 0.04% / 32.4 MiB | Yes |
| 156/s (6x = 3x + flash sale) | 156/s | 0.910 s | 3.023 s | 5.296 s | 11.40% / 574.6 MiB | 8.01% / 34.0 MiB | Yes |
| 500/s | 500/s | 1.185 s | 4.620 s | 5.752 s | 46.33% / 563.1 MiB | 2.74% / 36.2 MiB | Yes |
| 1,000/s | 1,000/s | 1.690 s | 4.737 s | 5.036 s | 44.86% / 713.5 MiB | 4.65% / 40.5 MiB | Yes |
| 2,000/s | 2,000/s | 6.573 s | 10.367 s | 10.716 s | 136.98% / 648.3 MiB | 7.12% / 45.2 MiB | Yes |
| 4,000/s | 4,000/s | 29.855 s | 48.221 s | 50.217 s | 99.78% / 554.6 MiB | 9.49% / 49.7 MiB | No (breaking point) |
| 8,000/s | 8,000/s | 34.802 s | 60.282 s | 63.088 s | 81.88% / 692.5 MiB | 13.43% / 64.0 MiB | No |

At 4,000 events/s (1,486 files in 30s), Spark processed 69 batches (`107,171` of `115,796` distinct keys) across the 75s total run before shutdown, hitting the 30-second freshness breaking point between **2,000 and 4,000 events/s** under `--max-files-per-trigger 20`.

### Freshness alert fire and clear proof

Evidence: `results/20261217_alert_fire_clear.txt` (Mailpit UI/API confirmed 2 delivered emails):

- `2026-12-17T16:40:45Z`: **FIRING** — `landed_to_queryable=46.312s` (`pending_files=5`, `oldest_pending=46.312s`) -> `[FIRING]` email sent to `ops-oncall@kloudkart.local`.
- `2026-12-17T16:40:51Z`: **BREACH (suppressed)** — `landed_to_queryable=52.944s` -> no duplicate email sent.
- `2026-12-17T16:41:33Z`: **CLEAR** — `landed_to_queryable=7.395s` (`pending_files=0`) -> `[CLEAR]` email sent and reconciliation returned `RECONCILIATION OK` (`543` raw events, `14` quarantined).

## Before / after

| Query / stage | Before (bind mount, 5s trigger) | After (named volume, 1s trigger) | Change |
|---|---:|---:|---|
| Clean normal median | 30.430 s | 1.278 s | -29.152 s (target met) |
| Clean normal worst | 49.076 s | 12.436 s | -36.640 s (target met) |
| Stepped load (up to 2,000/s) | 73.619 s median (combined) | 6.573 s median / 10.716 s worst | Target met through 2,000/s; breaks between 2,000/s and 4,000/s |

## Caveats

- Windows Docker Desktop bind-mount folder listing was the main bottleneck in the original 5-second-trigger run; named volumes eliminated host-mount listing overhead.
- At 4,000 and 8,000 events/s, the 45-second post-load drain intentionally stopped before draining 100% of files so the breach and backlog rate could be measured cleanly.
- All stepped-load tests ran inside the Spark container alongside the stream (`2 CPUs / 4 GB`) so the generator and Spark shared container resources; the generator still hit its full requested rate up to 8,000 events/s.
