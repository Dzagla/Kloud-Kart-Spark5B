# Kloud Kart Streaming Runbook

## Start

1. Create `.env` from `.env.example` and fill the local database secrets.
2. Start containers:

   `docker compose up -d --build`

3. Apply the schema once:

   `Get-Content -Raw jobs/tables.sql | docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart`

4. Start the stream:

   `docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 1`

## Stop

Press Ctrl-C in the stream terminal and wait for Spark to exit. Do not delete the checkpoint while stopping.

## Cold-run validation

The runbook was validated in the following order:

1. Stop PostgreSQL and Spark with `docker compose stop db spark`.
2. Start PostgreSQL and Spark with `docker compose start db spark`.
3. Confirm both containers are healthy.
4. Query PostgreSQL with a one-row test.
5. Run reconciliation.
6. Run the 30-second alert check.
7. Start the stream with one file per trigger.

Validation on 2026-12-15:

- PostgreSQL restarted healthy.
- The database query returned `cold_run_ok`.
- Reconciliation returned `RECONCILIATION OK`.
- The alert correctly remained in breach for an accumulated backlog.
- The stream start command reached `Streaming started`.
- The stream was stopped after startup was confirmed.

## Healthy

- PostgreSQL raw, quarantine, and scoreboard tables respond.
- `processed_batches.queryable_at - landed_at` remains under 30 seconds.
- The stream process is running and new batch IDs appear.
- The scoreboard matches a raw-event group by.

Check reconciliation:

`docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py reconcile`

Check freshness (single check, or polling every 10s with Mailpit SMTP notifications):

`docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py alert --threshold-seconds 30 --smtp-host mailpit --smtp-port 1025`

`docker compose exec -d spark python3 /opt/kloudkart/jobs/pipeline.py alert --threshold-seconds 30 --interval-seconds 10 --smtp-host mailpit --smtp-port 1025`

Check quarantine health summary:

`docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py quarantine-health`

## Stuck

1. Check Docker: `docker compose ps`.
2. Check Spark UI at the configured port.
3. Run reconciliation.
4. Check PostgreSQL for recent `processed_batches`.
5. If the job is not writing for two checks, stop and restart it.

## Freshness alert

### Alert policy and defense

- **Threshold:** `30 seconds` on `max(last_batch_latency, oldest_unprocessed_file_age)`. Checking both the latest committed batch and any unprocessed file in `landing/` ensures the alert still fires if the Spark stream crashes or stops writing.
- **Check interval:** `10 seconds` (`--interval-seconds 10`). Fast enough to catch a breach well within a minute without adding noticeable database or directory-listing load.
- **Repeat and clear rules:** State is persisted in `/opt/kloudkart/checkpoints/freshness_alert_state` (`CLEAR` or `BREACH`). An alert fires and emails `ops-oncall@kloudkart.local` (via Mailpit `mailpit:1025`) **only** on `CLEAR -> BREACH`, never on consecutive breach checks (preventing per-minute spam during a sustained flash sale or backlog). A recovery notice sends **only** on `BREACH -> CLEAR`.
- **Owner and first response:** The on-call operations owner acts first using the steps below.

When it fires:

1. Confirm the latest `landed_at` and `queryable_at` rows in `processed_batches` and check `pending_files`.
2. Check Docker CPU and memory (`docker stats --no-stream`).
3. Check PostgreSQL health (`docker compose ps`).
4. Restart the stream if it is stopped or checkpoint-stuck (`docker compose exec -T spark spark-submit ...`).
5. Increase `--max-files-per-trigger` temporarily for backlog recovery only.
6. Do not delete the checkpoint during a backlog recovery.

The clear event means all pending files are drained and the newest committed file is back under 30 seconds (verified in `results/20261217_alert_fire_clear.txt`: fired at 46.312s, suppressed repeat at 52.944s, cleared at 7.395s).

## Reconciliation query

The reconciliation subcommand reads all landing files with the same rules as the stream. Raw event count must equal distinct feed keys. The scoreboard must match a group-by over raw events.

## Drill 1: Job dies mid-batch

1. Do not delete `checkpoints/`.
2. Restart Spark with the same checkpoint and same command.
3. Spark reuses its batch position. `processed_batches` prevents a replayed batch from being applied twice.
4. Raw event primary keys prevent re-uploaded event rows from doubling.
5. Run reconciliation.
6. Verify raw and scoreboard counts are unchanged from the pre-death reconciliation except for genuinely new files.
7. If reconciliation differs, preserve logs and do not reset the database or checkpoint until a data lead reviews them.

### Drill 1 evidence

- Baseline before the live burst: 46,737 raw events and 46,737 scoreboard events.
- Immediate state after the first interrupted stream: 48,478 raw events and 48,478 scoreboard events.
- State after the recovered stream: 82,123 raw events and 82,123 scoreboard events.
- Final reconciliation: 82,123 distinct feed keys, 82,123 raw events, 2,156 quarantined rows, and no scoreboard mismatch.
- The stream was recovered with the existing checkpoint. It was not deleted or rebuilt.

When is it safe to delete the checkpoint?

Never for a normal restart or Drill 1. Deleting it makes Spark reprocess old files as new batches and may require rebuilding raw and scoreboard tables.

## Drill 2: Scoreboard aggregation changes

1. Stop the stream.
2. Preserve the old checkpoint and do not reuse it.
3. Deploy the changed job into a new checkpoint location.
4. Reset or rebuild the scoreboard only, not raw events.
5. Rebuild each scoreboard row from raw events using the new query grain.
6. Restart with a new checkpoint and reconcile raw events separately.
7. Verify one switch-over snapshot against the scoreboard.

### Drill 2 evidence

- Requested change: add purchase revenue to each minute/category/event scoreboard row.
- Old scoreboard snapshot: `scoreboard_before_drill2`, 467 rows and 82,123 event counts.
- Old checkpoint: preserved in `checkpoints_before_drill2/`.
- New checkpoint: `/opt/kloudkart/checkpoints/drill2_new`.
- Rebuilt scoreboard: 467 rows, 82,123 event counts, and 4,315,172.86 purchase revenue.
- Final reconciliation: 82,123 raw events and 82,123 scoreboard events; no mismatch.

The old checkpoint is not copied forward because its state may implement the old query semantics. It is retained for forensics.
