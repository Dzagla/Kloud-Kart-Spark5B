# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data Engineering

## Context

The normal capture produced 15,639 rows in 10 minutes, or about 26 events per second. The flash-sale impact raises traffic, and the expected future volume is roughly triple today's volume. The system must be queryable within 30 seconds and preserve exact finance and duplicate safety.

## Target

Landed-to-queryable latency must stay under 30 seconds on 2 CPUs and 4 GB.

## Method

The host was 11th Gen Intel(R) Core(TM) i7-1165G7 at 31.7 GB RAM. The Spark container was pinned to 2 CPUs and 4 GB. Generator tests used 30, 100, 500, 1,000, and 2,000 requested events per second for 20 seconds per step.

## Alternatives considered

### Alternative A: Poll one folder every minute

- **How it would work:** A short host process lists files, parses rows, and upserts PostgreSQL.
- **Why it is attractive:** Lower operational cost and sufficient for the observed 26 events per second.
- **Why rejected for the current guarantee:** A one-minute polling interval cannot remain comfortably under a 30-second target.

### Alternative B: Use a continuously running Python loader

- **How it would work:** A watcher observes complete files and writes transactions to PostgreSQL.
- **Why it is attractive:** Simple and low cost.
- **Why rejected for this proof:** It needs custom checkpoint, at-least-once, re-upload, and recovery logic. The brief already benefits from a repeatable streaming checkpoint.

### Alternative C: Spark Structured Streaming

- **How it would work:** File stream, checkpoint, transactionally keyed writes, and reconciliation.
- **Why it is attractive:** Exactly the restart and live-file behavior the brief asks for.
- **Why rejected as a capacity-only purchase:** Today's 26 events per second does not use much of Spark's capacity.

## Results

| Scenario | Runs | Requested rate | Achieved rate | Target met? |
|---|---:|---:|---:|---|
| Normal capture | 1 | none | about 26/s | Yes |
| Step 1 | 1 | 30/s | 30/s | Yes |
| Step 2 | 1 | 100/s | 100/s | Yes |
| Step 3 | 1 | 500/s | 500/s | Yes |
| Step 4 | 1 | 1000/s | 1000/s | Yes |
| Step 5 | 1 | 2000/s | 2000/s | Not enough latency evidence to claim |

The generator reached 2,000 events per second. It did not find a breaking point; it found the ceiling of the test setup.

## Verdict

Spark is not justified as a throughput engine for today's 26 events per second or a simple tripled future volume near 78 events per second. A continuously running Python file watcher would be smaller and cheaper if it receives a short checkpoint and idempotency implementation. Spark is justified only as an operational decision when the expected volume or operational complexity exceeds that simpler design, or when a queue and replay-safe checkpointing become required.

The answer flips when sustained measured throughput or folder ingestion creates more than a 30-second backlog. This run did not reach that volume. The first useful re-evaluation point is above 2,000 events per second or when file count growth makes the folder listing itself exceed the target.

## Consequences

- **What this buys:** Restartable streaming and a stronger incident story.
- **What this costs:** Spark startup, checkpoint operations, and more on-call knowledge.
- **What it costs the client if I am wrong:** Paying for Spark without volume need, or meeting today's volume only by extending a design that was not fair to the simpler alternative.
- **What would make me revisit this:** Sustained volume over 78 events per second, a flash-sale multiplier, queue adoption, or repeated freshness breaches.

## What this survives

The test survives normal and stepped loads through 2,000 requested events per second. A future volume above that remains unverified.
