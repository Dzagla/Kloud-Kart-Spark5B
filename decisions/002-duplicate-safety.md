# ADR-002: Duplicate safety for raw events and scoreboard counts

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data Engineering

## Context

A whole-afternoon re-upload creates new file names containing the same shopper events. Spark `foreachBatch` is also at least once.

## Decision

Use `event_id` as the stable business primary key for raw events and `batch_id` as the processed-batch primary key. The raw insert uses `ON CONFLICT DO NOTHING RETURNING`; the scoreboard updates only from those returned rows.

## Alternatives considered

### Alternative A: File name as deduplication key

- **How it would work:** Ignore or claim source file names.
- **Why it is attractive:** Re-uploaded files have new names, so old names are not seen.
- **Why rejected:** It cannot detect duplicate event rows inside a replayed file set.

### Alternative B: Raw event primary key alone

- **How it would work:** Store raw events once and leave scoreboard updates to batch counts.
- **Why it is attractive:** It protects the raw table.
- **Why rejected:** A batch replay could update the scoreboard even if no raw rows are inserted.

### Alternative C: Both keys

- **How it would work:** Claim batch IDs and enforce event IDs.
- **Why it is attractive:** It covers replayed batches and re-uploaded files.
- **Why rejected:** None.

## Consequences

- **What this buys:** A plain yes on re-upload safety for raw events and the scoreboard.
- **What this costs:** Event IDs must remain unique and stable.
- **What it costs the client if I am wrong:** Missing or double-counted shopper events.
- **What would make me revisit this:** Evidence that event IDs are regenerated across systems or are not stable.

## What this survives

It survives duplicate rows inside a file, a replay under new file names, and an at-least-once Spark batch replay.
