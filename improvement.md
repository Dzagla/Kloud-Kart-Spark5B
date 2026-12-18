# Improvement beyond the brief: Quarantine health scoreboard

## The problem it solves

Bad feed rows can hide behind a healthy count. Nana's team needs to know when malformed or too-late events are rising enough to affect a decision.

## What I built

I built the `quarantine_health` PostgreSQL view in `jobs/tables.sql` and a matching `quarantine-health` summary command in `jobs/pipeline.py` backed by the `quarantine` table:

- `quarantine_health` groups rejected rows by `date_trunc('minute', COALESCE(landing_time, ingest_time))`, normalized `reason_class`, and exact `reason`, tracking `quarantine_count`, `affected_files`, and `latest_ingest_time`.
- `docker compose exec -T spark python3 /opt/kloudkart/jobs/pipeline.py quarantine-health` prints total quarantined rows and affected files per reason class (verified in `results/20261217_alert_fire_clear.txt`: 4 classes totaling 14 rows across the test run).

## What it is worth to Nana

It separates real shopper behavior from data quality problems and gives the on-call team a first place to look before a promotion decision is made.

## What it cost

It adds database storage for rejected lines, but it avoids silently losing evidence and reduces the investigation time after a feed incident.
