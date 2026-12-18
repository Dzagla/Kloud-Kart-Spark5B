# Memo to Nana

**From:** Data Engineering
**Date:** 2026-12-17
**Subject:** Live shopper activity trial result

## What I found

The incoming shopper feed contains repeated events, invalid quantities, unparseable or missing product codes, inconsistent currency formats, malformed rows, and events arriving hours after they happened. Without safeguards, duplicates would double-count purchases and late files would distort closed minutes. Every defect is now isolated in a separate review table—along with a new bad-data health summary—rather than silently dropped or allowed to inflate sales totals.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live shopper numbers under 30s | Met | Normal traffic reached analytics in 1.3s median and 12.4s worst on ordinary hardware |
| Exact, duplicate-safe purchases | Proven (Yes) | Re-uploading an afternoon's files under new names left purchase and event totals unchanged |
| Survives feed hiccups & crashes | Proven | Recovering from a mid-batch stop and out-of-order files matched source totals exactly |
| Live promotion scoreboard | Working | Per-category views, cart adds, purchases, and purchase revenue update by the minute |
| Freshness alert | Proven | Fired one alert email at 46.3s during a forced pause, suppressed repeats, and cleared at 7.4s |
| Improvement beyond the brief | Built | Added a bad-data health view tracking rejected rows by reason and minute |

## What I recommend

- **Re-upload risk: No.** Because every event carries a unique identifier enforced inside the database and each batch updates the scoreboard only for genuinely new events, re-sending old files under new names cannot double-count either raw purchases or scoreboard totals.
- **Right-sized system:** On ordinary hardware (2 processor cores and 4 GB memory), the system handled today's traffic (~26 events/s), tripled growth (~78 events/s), and a tripled flash sale (~156 events/s) under 9 seconds worst-case, staying under 30 seconds all the way up to 2,000 events/s before breaking between 2,000 and 4,000 events/s. For today's volume alone, this streaming engine is **larger than strictly needed**—a simpler continuous loader would use far less memory—so keep it only if you want built-in crash recovery and an easy switch if you later move from folder drops to a live message queue.

## What I could not stand behind

- I could not reconcile daily purchase revenue against Finance because no Finance ledger was supplied in this trial.
- I did not build and time a separate lightweight continuous loader side by side against the current engine, so the simpler alternative's savings are argued from measured resource headroom rather than a direct head-to-head run.
- Because shared host folders on Windows slowed down as file counts grew, the passing sub-30-second speeds depend on running the feed inside dedicated local container storage and archiving processed files periodically.

*AI-use note: An AI assistant was used to help review code, diagnose alert/load-test bottlenecks, and tighten report formatting; all pipeline logic, runs, and decisions were verified locally.*
