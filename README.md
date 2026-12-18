# Kloud Kart Live Shopper Activity

This project implements a live shopper-event pipeline for Module 5B. It reads CSV micro-batches with Spark Structured Streaming, validates and quarantines malformed or late rows, writes duplicate-safe results to PostgreSQL, and maintains a per-category, per-minute scoreboard.

## What is included

- `jobs/pipeline.py`: Spark streaming, reconciliation, and freshness alert commands
- `jobs/tables.sql`: PostgreSQL tables and indexes
- `data_findings.md`: feed diagnosis and reconciliation
- `latency_report.md`: measured freshness results
- `runbook.md`: operational startup, checks, and incident recovery
- `postmortem.md`: blameless incident timeline
- `memo.md`: one-page business summary
- `improvement.md`: additional quarantine-health improvement
- `decisions/`: architecture decision records
- `results/`: replay, reconciliation, alert, and load-test evidence

## Requirements

- Docker with Docker Compose
- Python 3.9 or newer on the host
- 2 CPU and 4 GB memory available for the Spark container
- Your instructor-provided feed cohort name

## Setup

Create the local environment file:

```powershell
Copy-Item .env.example .env
```

Set a strong, unique value for both `POSTGRES_PASSWORD` and `PGPASSWORD` in `.env`. Keep `.env` private. It is ignored by Git.

Build and start PostgreSQL and Spark:

```powershell
docker compose up -d --build
docker compose ps
```

Wait until the database reports as healthy.

Create the database tables:

```powershell
Get-Content -Raw jobs/tables.sql | docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart
```

The username and database names in this command match the example environment file. If you changed them in `.env`, use those values instead.

## Generate the feed

Capture a normal feed. When `LANDING_DIR` is a Docker named volume (`spark_landing_v3`), run the generator inside the Spark container so it writes directly to `/opt/kloudkart/landing`:

```powershell
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 10
```

(If `.env` uses the default bind mount `LANDING_DIR=./landing`, you can also run `python event_generator.py --cohort cohort_1 --out ./landing --minutes 10` on the host.)

Replace `cohort_1` with the cohort assigned to you.

Generate a flash sale:

```powershell
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --flash-sale --minutes 20
```

Stop the generator with Ctrl+C.

## Start the pipeline

Start Spark with a 1-second trigger and one file per micro-batch:

```powershell
docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 1
```

Keep this command running to process the live folder. Stop it with Ctrl+C.

The Spark container reads the landing and checkpoint folders from:

- Landing: `/opt/kloudkart/landing`
- Checkpoint: `/opt/kloudkart/checkpoints`

For the measured setup, set `LANDING_DIR=spark_landing_v3` and
`CHECKPOINT_DIR=spark_checkpoints_v3` in `.env`. Named volumes avoid the
Docker Desktop bind-folder listing delay found in the original setup.

## Apply the SQL schema

The schema creates:

- `raw_events`: one deduplicated row per event ID
- `quarantine`: malformed, invalid, or too-late rows
- `processed_batches`: batch transaction records
- `scoreboard`: per-category, per-event-type, per-minute counts and purchase revenue
- `quarantine_health`: view summarizing quarantined rows by minute, reason class, and affected files

The checkpoint is development state and should not be deleted during a normal restart.

## Reconcile the feed

Run reconciliation inside Spark:

```powershell
docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py reconcile
```

Successful reconciliation prints `RECONCILIATION OK`.

The check verifies:

- Physical lines read
- Header lines
- Valid feed rows
- Distinct event IDs
- Duplicate appearances
- Quarantined rows
- Raw rows in PostgreSQL
- Scoreboard rows against raw events

## Prove re-upload safety

Record counts, replay existing files under new names, process the replay, and reconcile again:

```powershell
docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT count(*) FROM raw_events; SELECT count(*) FROM scoreboard; SELECT count(*) FROM quarantine;"

python event_generator.py --replay ./landing --out ./landing

docker compose exec -T spark spark-submit /opt/kloudkart/jobs/pipeline.py reconcile

docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT count(*) FROM raw_events; SELECT count(*) FROM scoreboard; SELECT count(*) FROM quarantine;"
```

Raw events and scoreboard counts must remain unchanged after replay.

## Check freshness

Start the Mailpit alert catcher if desired:

```powershell
docker compose --profile alerts up -d
```

Run a single freshness check (or add `--interval-seconds 10` for continuous polling):

```powershell
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py alert --threshold-seconds 30 --smtp-host mailpit --smtp-port 1025
```

An exit status of `1` means the measured landed-to-queryable time (including any unprocessed pending files) exceeded 30 seconds. The command sends a `[FIRING]` or `[CLEAR]` email to Mailpit only on state transitions.

The alert threshold, interval, repeat suppression, responsible on-call role, and first response steps are documented in [runbook.md](runbook.md).

## Check quarantine health

```powershell
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py quarantine-health
```

## Query PostgreSQL

The database is available on the host port configured by `POSTGRES_PORT`, normally `5432`.

```powershell
docker compose exec db psql -U kloudkart -d kloudkart
```

Useful checks:

```sql
SELECT * FROM processed_batches ORDER BY batch_id DESC LIMIT 10;

SELECT category, event_type, minute_start, event_count
FROM scoreboard
ORDER BY minute_start DESC, category, event_type;

SELECT reason, count(*)
FROM quarantine
GROUP BY reason
ORDER BY count(*) DESC;
```

## Load tests

Run stepped generator tests against a live stream:

```powershell
python event_generator.py --cohort loadtest_30 --out ./landing --rate 30 --minutes 1
python event_generator.py --cohort loadtest_100 --out ./landing --rate 100 --minutes 1
python event_generator.py --cohort loadtest_500 --out ./landing --rate 500 --minutes 1
python event_generator.py --cohort loadtest_1000 --out ./landing --rate 1000 --minutes 1
python event_generator.py --cohort loadtest_2000 --out ./landing --rate 2000 --minutes 1
```

Record the requested and achieved rates, landed-to-queryable time, host CPU and RAM, and Spark container CPU and memory for every step.

## Stop the stack

Stop containers without deleting database or named-volume data:

```powershell
docker compose stop
```

Start them again with:

```powershell
docker compose start
```

## Security

- Never commit `.env`.
- Never put database credentials in code, reports, SQL, or command output.
- The pipeline reads database credentials from environment variables at runtime.
- Do not print `.env` or database connection strings in evidence files.

## Documentation

- [Data findings](data_findings.md)
- [Latency report](latency_report.md)
- [Runbook](runbook.md)
- [Post-mortem (Drill 1)](postmortem.md)
- [Post-mortem (Drill 2)](postmortem_drill2.md)
- [Client memo](memo.md)
- [Improvement](improvement.md)
- [Architecture decisions](decisions/)

## AI-use disclosure

An AI assistant was used to review code, diagnose alert/checkpoint/timestamp edge cases, and tighten report formatting; all pipeline runs, SQL checks, and engineering decisions were executed and verified locally.