# Kloud Kart Live Shopper Activity

This project implements a live shopper-event pipeline for Module 5B. It reads CSV micro-batches with Spark Structured Streaming, validates and quarantines malformed or late rows, writes duplicate-safe results to PostgreSQL, and maintains a per-category, per-minute scoreboard.

## What is included

- `jobs/pipeline.py`: Spark streaming, reconciliation, and freshness alert commands
- `jobs/tables.sql`: PostgreSQL tables and indexes
- `data_findings.md`: feed diagnosis and reconciliation
- `latency_report.md`: measured freshness results
- `runbook.md`: operational startup, checks, and incident recovery
- `postmortem.md`: blameless Drill 1 incident timeline
- `postmortem_drill2.md`: blameless Drill 2 checkpoint-switch timeline
- `memo.md`: one-page business summary
- `improvement.md`: additional quarantine-health improvement
- `decisions/`: architecture decision records
- `results/`: replay, reconciliation, alert, and load-test evidence; drill logs are grouped under `results/drills/`

`jobs/pipeline.py` exposes subcommands with separate responsibilities:

- `stream`: reads folder files and writes raw, quarantine, batch, and scoreboard rows.
- `reconcile`: compares the landing files and their distinct valid event IDs with PostgreSQL.
- `migrate-scoreboard`: rebuilds scoreboard rows from `raw_events` after a checkpoint-breaking change.
- `alert`: checks landed-to-queryable lag and optionally sends state-transition email alerts.
- `quarantine-health`: summarizes quarantine reasons and affected files.

## Requirements

- Docker with Docker Compose
- Python 3.10.12 in the Spark container (`python3 --version`) and Spark 4.1.3 for the recorded runs
- Docker Engine 29.9.3 and Docker Compose v5.7.1 for the recorded runs
- 2 CPU and 4 GB memory available for the Spark container
- Your instructor-provided feed cohort name

## Setup

Create the local environment file:

```powershell
Copy-Item .env.example .env
```

Set a strong, unique value for both `POSTGRES_PASSWORD` and `PGPASSWORD` in `.env`. Keep `.env` private. It is ignored by Git.
Rotate both values if an example or old value was ever reused, and never reuse a local password in another environment.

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

(Use the container command above for the measured named-volume setup; if you deliberately use a host bind mount, keep the `.env` and
container/host paths paired and use only container-relative paths in evidence.)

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
`v1` and `v2` names were earlier bind/named-volume experiments. `v3` is the
measured configuration: a Docker named volume for landing data and a Docker
named volume for checkpoints. Do not migrate or copy checkpoint data between
v1/v2/v3; preserve a checkpoint together with its `.kloudkart_run_id`.

## Apply the SQL schema

The schema creates:

- `raw_events`: one deduplicated row per event ID
- `quarantine`: malformed, invalid, or too-late rows
- `processed_batches`: batch transaction records
- `scoreboard`: per-category, per-event-type, per-minute counts and purchase revenue
- `quarantine_health`: view summarizing quarantined rows by minute, reason class, and affected files

Key column contracts:

| Table | Required / primary key columns | Notes |
|---|---|---|
| `raw_events` | `event_id TEXT PRIMARY KEY`; `event_time TIMESTAMPTZ NOT NULL`; `category TEXT NOT NULL`; `event_type TEXT NOT NULL`; `source_file TEXT NOT NULL` | `quantity INTEGER` and `unit_price NUMERIC(12,2)` may be null for non-purchase data. |
| `quarantine` | `quarantine_id BIGINT PRIMARY KEY`; `raw_text TEXT NOT NULL`; `source_file TEXT NOT NULL`; `reason TEXT NOT NULL` | Append-only; replayed malformed rows are not deduplicated. |
| `processed_batches` | `(run_id TEXT, batch_id BIGINT) PRIMARY KEY`; `batch_file TEXT NOT NULL`; `queryable_at TIMESTAMPTZ NOT NULL` | One transaction record per stream run and batch. |
| `scoreboard` | `(category TEXT, event_type TEXT, minute_start TIMESTAMPTZ) PRIMARY KEY`; `event_count BIGINT NOT NULL`; `purchase_revenue NUMERIC(18,2) NOT NULL` | Revenue is GHS. It is the sum of `quantity * unit_price` for purchase rows. |

The 30-minute late-data rule is implemented by rejecting `landing_time - event_time > 30 minutes`.
More than 30 minutes late is quarantined as `too_late:<age>m`; timestamps more than 5 minutes in the future are
quarantined as `future_timestamp:<age>m`. Short rows, invalid fields, and unknown products use the reason names
shown in reconciliation output.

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

docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --replay /opt/kloudkart/landing --out /opt/kloudkart/landing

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

## Rehearse operational drills

Run drills only against an isolated lab stack and disposable data: Drill 1 kills the Spark container, and Drill 2 changes the checkpoint and scoreboard state. The runbook contains the complete sequence and recovery checks:

- [Drill 1: mid-batch container kill](runbook.md#drill-1-job-dies-mid-batch)
- [Drill 2: checkpoint-breaking scoreboard change](runbook.md#drill-2-scoreboard-aggregation-changes)

The key recovery commands are:

```powershell
# Drill 1: restart Spark and resume using the existing checkpoint
docker compose up -d spark
docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 10 > /tmp/stream_recover.log 2>&1"
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py reconcile

# Drill 2: rebuild the scoreboard, then start with a new checkpoint
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py migrate-scoreboard
docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/pipeline.py stream --trigger-seconds 1 --max-files-per-trigger 5 --checkpoint-dir /opt/kloudkart/checkpoints/drill2_new > /tmp/drill2_new.log 2>&1"
docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py reconcile
```

For Drill 2, stop the existing stream and preserve its checkpoint before running these commands, as detailed in the runbook. Do not run either drill against a production or otherwise valuable database.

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

Run stepped generator tests against a live stream. The measured runs in `latency_report.md` used the named volumes, so the generator runs inside the Spark container, and the stream was started with `--trigger-seconds 1 --max-files-per-trigger 20`:

```powershell
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_30 --out /opt/kloudkart/landing --rate 30 --minutes 1
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_100 --out /opt/kloudkart/landing --rate 100 --minutes 1
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_500 --out /opt/kloudkart/landing --rate 500 --minutes 1
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_1000 --out /opt/kloudkart/landing --rate 1000 --minutes 1
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_2000 --out /opt/kloudkart/landing --rate 2000 --minutes 1
docker compose exec -T spark python3 /opt/kloudkart/event_generator.py --cohort loadtest_4000 --out /opt/kloudkart/landing --rate 4000 --minutes 1
```

Record the requested and achieved rates, landed-to-queryable time, host CPU and RAM, and Spark container CPU and memory for every step.
Record `RECONCILIATION OK` for each step before retaining it as success evidence. For isolated runs, drain the
queue and reconcile after each step; do not apply `jobs/tables.sql` destructively between steps because it drops
the data and the `quarantine_health` view. The 2026-12-18 isolated run is the final pass. Reconciliation failures
in the earlier 2026-12-17 high-rate file are historical backlog tests and are identified in `results/README.md`.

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
- Use container-relative or relative paths in evidence. Before submitting, search for `C:\Users\` and remove host usernames or machine-specific absolute paths.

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

AI assistance supported review of `jobs/pipeline.py` and `event_generator.py`, and drafting/review of `data_findings.md`, `latency_report.md`, the architecture decision records, `runbook.md`, both postmortems, `memo.md`, `improvement.md`, and this README. Pipeline runs, SQL checks, measured values, and engineering decisions were executed and verified locally; AI did not independently perform or attest to runtime measurements.