# ADR-001: How to write streaming batches to PostgreSQL

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data Engineering

## Context

The stream must update PostgreSQL safely, avoid row-by-row latency, and make a replayed micro-batch harmless.

## Decision

Use `foreachBatch` with a single psycopg transaction per Spark micro-batch. Staging tables receive the valid and quarantined rows, then SQL upserts populate raw events and add only returned new rows to the scoreboard.

## Alternatives considered

### Alternative A: Plain JDBC append

- **How it would work:** Spark writes each batch directly into PostgreSQL.
- **Why it is attractive:** Simple and low code.
- **Why rejected:** A repeated batch would duplicate raw events and the scoreboard.

### Alternative B: JDBC staging plus SQL upsert

- **How it would work:** Copy batch rows to PostgreSQL staging and run SQL in one transaction.
- **Why it is attractive:** It reduces driver round trips.
- **Why rejected:** The Spark JDBC writer cannot run `INSERT ... ON CONFLICT ... RETURNING`, so the scoreboard could not be driven from only the genuinely new rows. The batch claim, raw insert and scoreboard update also could not share one transaction.

### Alternative C: Psycopg staging in one transaction

- **How it would work:** Claim the batch ID, copy valid and quarantine data, insert absent raw events, and update the scoreboard.
- **Why it is attractive:** Atomic and fast enough for the measured volume.
- **Why rejected:** Not rejected: this is the chosen design. Its costs are listed under Consequences.

## Consequences

- **What this buys:** Fast batch writes, duplicate protection, and atomic batch application.
- **What this costs:** A batch database transaction and operational monitoring of PostgreSQL.
- **What it costs the client if I am wrong:** Duplicate purchase counts or partial batch state.
- **What would make me revisit this:** Sustained feed volume or transaction latency beyond the freshness target.

## What this survives

This survives repeated Spark batches, process restarts, and re-uploaded files. Raw events and scoreboard updates are in the same transaction.
