# ADR-003: Late data handling

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data Engineering

## Context

The feed contains event timestamps that are seconds, minutes, or hours behind file landing time.

## Decision

Compare event time with the file landing time. Events up to 30 minutes late are inserted and placed in their event-time minute bucket. Events older than 30 minutes are quarantined with a reason.

## Alternatives considered

### Alternative A: Accept all late events

- **Why attractive:** Preserves every parsed event.
- **Why rejected:** Extremely late events can create inaccurate historical buckets and delay reconciliation.

### Alternative B: Drop late events

- **Why attractive:** Simple.
- **Why rejected:** Silently wrong numbers.

### Alternative C: Quarantine beyond 30 minutes

- **Why attractive:** Audible and reversible.
- **Why rejected:** Not rejected: this is the chosen design. Its costs are listed under Consequences.

## Consequences

- **What this buys:** Predictable historical updates and a visible residual-data queue.
- **What this costs:** A small number of valid but old events are held outside the scoreboard.
- **What it costs the client if I am wrong:** Historical purchase counts may be understated.
- **What would make me revisit this:** Finance evidence that an older threshold is operationally required.

## What this survives

It survives out-of-order file arrival and normal 2–24 minute event delay within the documented threshold.
