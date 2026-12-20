# Kloud Kart Streaming Runbook

## Start

1. Create `.env` from `.env.example` and fill the local database secrets.
2. Start containers:

   ```bash
   docker compose up -d --build
   ```

3. Apply the schema once (portable across bash, WSL, and macOS/Linux; in PowerShell use `Get-Content -Raw jobs/tables.sql | docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart`):

   ```bash
   docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart < jobs/tables.sql
   ```

4. **Check that no stream is already running** before starting a new one (two streams against the same checkpoint will conflict, though `pipeline.py stream` also enforces `<checkpoint_dir>/.stream.lock` via `fcntl.flock`):

   ```bash
   docker compose exec -T spark bash -c "ps -ef | grep '[p]ipeline.py stream' || echo 'No stream running'"
   ```

5. Start the stream:

   ```bash
   docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 1
   ```

## Stop

Press `Ctrl-C` in the stream terminal (or run `docker compose exec -T spark pkill -INT -f '[p]ipeline.py stream'`) and wait for Spark to exit cleanly. Do not delete `/opt/kloudkart/checkpoints` while stopping.

## Cold-run validation

The runbook was validated in the following order:

1. Stop PostgreSQL and Spark with `docker compose stop db spark`.
2. Start PostgreSQL and Spark with `docker compose start db spark`.
3. Confirm both containers are healthy (`docker compose ps`).
4. Query PostgreSQL (`SELECT 'cold_run_ok';`).
5. Run reconciliation (`reconcile`).
6. Run the 30-second alert check (`alert`).
7. Verify no duplicate stream is running, then start the stream with one file per trigger.

## Healthy

- PostgreSQL `raw_events`, `quarantine`, `scoreboard`, and `quarantine_health` respond.
- `processed_batches.queryable_at - landed_at` remains under 30 seconds (`0.849s` median / `10.017s` worst in `results/20261218_normal_clockts.txt`).
- Exactly one `pipeline.py stream` process is running and new `(run_id, batch_id)` rows appear.
- `reconcile` prints `RECONCILIATION OK`.

Check reconciliation:

```bash
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py reconcile
```

Check freshness (single check, or polling every 10s with Mailpit SMTP notifications):

```bash
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py alert --warning-seconds 20 --threshold-seconds 30 --idle-clear-seconds 60 --smtp-host mailpit --smtp-port 1025
```

Check quarantine health summary:

```bash
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py quarantine-health
```

## Stuck

1. Check Docker: `docker compose ps`.
2. Check whether a stream process is alive inside the Spark container (`ps -ef | grep '[p]ipeline.py stream'`) and check Spark UI at the configured port (`4040`).
3. Run reconciliation (`reconcile`).
4. Check PostgreSQL for recent `processed_batches` (`SELECT run_id, batch_id, batch_file, queryable_at FROM processed_batches ORDER BY queryable_at DESC LIMIT 10;`).
5. If the job is stopped or stuck across two checks, verify no duplicate process holds `.stream.lock`, then restart it.
6. For unattended restart, use a host supervisor or container restart policy plus a post-start check. Do not rely on a second stream process to mask a lock conflict; the supervisor must wait for the first process to exit and release `.stream.lock`, then retry with bounded backoff.

## Freshness alert

### Alert policy, edge cases, and production routing

- **Thresholds (`--warning-seconds 20`, `--threshold-seconds 30`):** Warning logs at `> 20s` (providing 10s headroom before the SLA breaks), and `BREACH` (exit status `1`, email `[FIRING]`) triggers at `> 30s` per the lab SLA requirement.
- **Check interval (`--interval-seconds 10`):** Polls every 10s, catching a stalled stream within one cycle without adding noticeable DB or directory-listing load.
- **Repeat and clear rules:** State is persisted in `/opt/kloudkart/checkpoints/freshness_alert_state` (`CLEAR` or `BREACH`). An alert fires and emails `ops-oncall@kloudkart.local` **only** on `CLEAR -> BREACH`, never on consecutive breach checks (preventing alert storms during a flash-sale backlog). A `[CLEAR]` notice sends **only** on `BREACH -> CLEAR`.
- **Single slow batch followed by an idle feed (`--idle-clear-seconds 60`):** Because `alert` evaluates `max(recent_batch_lag, oldest_pending_file_age)`, a single slow batch (`>30s`) would stay stuck in `BREACH` forever if the feed then goes quiet (`pending_files=0`) and nothing new arrives to replace it. Treating `recent_batch_lag` as inactive once `pending_files=0` and `NOW() - last_queryable_at > 60s` clears the alert once the queue is genuinely empty and idle, while `oldest_pending_file_age` immediately catches any real stalled/stopped job with waiting files.
- **Production vs. lab delivery:** In this lab, Mailpit (`mailpit:1025`) acts as a local SMTP sink and `--interval-seconds` can run in a background process. In production, the `alert` subcommand should be triggered externally by a host `systemd` timer, cron, or Kubernetes `CronJob` (never relying solely on a loop inside the same Spark container) and routed to a real PagerDuty/Slack webhook or corporate SMTP relay.
- **Owner and first response:** The on-call operations owner acts first using the steps below.

When it fires:

1. Confirm the latest `landed_at` and `queryable_at` rows in `processed_batches` and check `pending_files`.
2. Check Docker CPU and memory (`docker stats --no-stream`).
3. Check PostgreSQL health (`docker compose ps`).
4. Check for an existing stream (`ps -ef | grep '[p]ipeline.py stream'`); restart the stream if it is stopped.
5. Increase `--max-files-per-trigger` temporarily for backlog recovery only.
6. Do not delete the checkpoint during a backlog recovery.

Verified on the current alert code in `results/20261218_alert_fire_clear.txt`: warned at `22.873s`, fired `[FIRING]` email at `35.575s`, suppressed repeat at `42.313s`, and cleared `[CLEAR]` email at `0.658s`.

## Drill 1: Job dies mid-batch

1. Confirm the Spark container/process is stopped (`docker compose ps` and `ps -ef | grep '[p]ipeline.py stream'`). If the container was killed (`docker compose kill spark`), bring it back first:
   ```bash
   docker compose up -d spark
   ```
2. **Do not delete `/opt/kloudkart/checkpoints`.** Verify `.kloudkart_run_id`, `offsets/`, and `commits/` are intact:
   ```bash
   docker compose exec -T spark ls -la /opt/kloudkart/checkpoints
   ```
3. Restart Spark with the **same checkpoint** and command (increase `--max-files-per-trigger` temporarily if draining a burst backlog):
   ```bash
   docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 10 > /tmp/stream_recover.log 2>&1"
   ```
4. `stream_command` reads the existing `.kloudkart_run_id`, so `(run_id, batch_id)` blocks any replayed batch while uncommitted/unpicked files process cleanly.
5. Run reconciliation and confirm `RECONCILIATION OK`:
   ```bash
   docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py reconcile
   ```
6. Verify raw and scoreboard counts match source feed distinct keys (`results/drills/20261218_drill1_real_kill.txt`: pre-kill `955`, post-kill `1,310`, recovered `2,985` raw & scoreboard events, `RECONCILIATION OK`).

When is it safe to delete the checkpoint?

Never for a normal restart or Drill 1. Deleting it resets `run_id` and `batch_id` and forces Spark to re-read every file in `landing/` (which inflates append-only `quarantine` even though `raw_events` and `scoreboard` stay deduplicated).

## Drill 2: Scoreboard aggregation changes

1. Stop the stream cleanly and confirm it has exited:
   ```bash
   docker compose exec -T spark bash -c "pkill -INT -f '[p]ipeline.py stream' || true; sleep 3; ps -ef | grep '[p]ipeline.py stream' || echo 'Stopped'"
   ```
2. Preserve the old checkpoint (do **not** reuse or delete it):
   ```bash
   docker compose exec -T spark bash -c "mkdir -p /opt/kloudkart/checkpoints/drill2_old_backup && cp -a /opt/kloudkart/checkpoints/commits /opt/kloudkart/checkpoints/offsets /opt/kloudkart/checkpoints/sources /opt/kloudkart/checkpoints/.kloudkart_run_id /opt/kloudkart/checkpoints/drill2_old_backup/"
   ```
3. Snapshot the old scoreboard and rebuild `scoreboard` from `raw_events` (not by replaying files) using `migrate-scoreboard`:
   ```bash
   docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py migrate-scoreboard
   ```
4. Deploy/start the updated job pointing to a **new checkpoint directory** (which generates a fresh `.kloudkart_run_id` so `batch_id=0` does not collide with pre-switch rows in `processed_batches`):
   ```bash
   docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 5 --checkpoint-dir /opt/kloudkart/checkpoints/drill2_new > /tmp/drill2_new.log 2>&1"
   ```
5. Verify new files landed after the switch are processed under the new `run_id` (not skipped) and run `reconcile`:
   ```bash
   docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT run_id, min(batch_id), max(batch_id), count(*) FROM processed_batches GROUP BY run_id;"
   docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py reconcile
   ```

Verified in `results/drills/20261218_drill2_switchover_proof.txt`: `run_id=6ce228ff554b` (`batches 0–11`, `2,985` raw) and `run_id=2833c77e4bc0` (`batches 0–9`, ingesting 5 post-switch files to `3,382` raw & scoreboard events, revenue `179,584.70`, `RECONCILIATION OK`).
