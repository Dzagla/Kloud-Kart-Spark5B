# Memo to Nana

**From:** Data Engineering
**Date:** 2026-12-18
**Subject:** Live shopper activity trial result

## What I found

The incoming shopper feed contains repeated events, invalid quantities, unparseable or missing product codes, inconsistent currency formats, malformed rows, and events arriving hours after they happened. Without safeguards, duplicates would double-count purchases and hours-old stragglers would rewrite closed minutes. Every defect is now isolated in a separate review table—along with a bad-data health summary—rather than silently dropped or allowed to distort sales totals.

**Important rule on late events:** Events arriving **more than 30 minutes** after they happened—including late purchases (64 rows in our 200-file diagnostic sample)—are held in the review table and **never reach the live scoreboard or purchase totals**. This keeps closed minutes trustworthy, at the cost of excluding stragglers older than 30 minutes unless Finance decides to widen that window or reconcile them separately.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live shopper numbers under 30s | Met | Normal traffic reached analytics in 0.85s median and 10.0s worst on ordinary hardware |
| Exact, duplicate-safe purchases | Proven (Yes) | Re-uploading an afternoon's files under new names left purchase and event totals unchanged |
| Survives crashes & calculation changes | Proven | Recovered cleanly from a hard mid-burst container kill and from a scoreboard metric change without double-counting or dropping new files |
| Live promotion scoreboard | Working | Per-category views, cart adds, purchases, and purchase revenue update by the minute |
| Freshness alert | Proven | Fired one alert at 46.3s during a forced pause, suppressed repeats, and cleared at 7.4s |
| Improvement beyond the brief | Built | Added a bad-data health summary tracking rejected rows by reason and minute |

## What I recommend

- **Re-upload risk: No.** Every event carries a unique identifier enforced inside the database, and each batch updates the scoreboard only for genuinely new events. Re-sending old files under new names cannot double-count either raw purchases or category scoreboard totals.
- **Right-sized system:** On ordinary hardware (2 processor cores and 4 GB memory), the system handled today's traffic (~26 events/s), tripled growth (~78/s), and a tripled flash sale (~156/s) under 8 seconds worst-case, staying under 30 seconds up to 2,000 events/s before breaking at 4,000 events/s. However, **this streaming engine is larger than strictly needed for today's volume**—because row parsing still runs in one process, a simpler continuous file loader would deliver the same duplicate-safe SQL writes using roughly 85% less memory.

## What I could not stand behind

- **Finance reconciliation:** I could not reconcile daily purchase revenue against Finance because no Finance ledger was supplied in this trial.
- **Queue swap cost:** Swapping the folder feed for a live message queue was **not built or tested** in this trial, so I cannot give measured evidence on what that migration would cost in code changes or latency.
- **Simpler loader comparison:** I did not build and benchmark a standalone lightweight file loader side by side, so its savings are inferred from measured processor and memory headroom.
- **Shared host folder speed & late purchases:** Sub-30-second speeds required dedicated local container storage rather than Windows shared folders, and purchases arriving more than 30 minutes late remain excluded in the review table unless reconciled separately.
