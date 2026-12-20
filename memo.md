# Memo to Nana

**From:** Data Engineering
**Date:** 2026-12-18
**Subject:** Live shopper activity trial result

## What I found

The shopper feed contains repeated events, invalid quantities, missing or unknown product codes, mixed currency units, malformed lines, and events arriving hours late. Unchecked, duplicates would double-count purchases and hours-old stragglers would rewrite closed minutes. Bad rows are isolated separately so they stay visible without inflating sales totals.

**Important trade-off on late purchases:** Events arriving **more than 30 minutes** after they occurred—including late purchases (`64` rows in the `200`-file sample)—are held aside and **excluded from the live scoreboard and purchase totals**. This keeps closed minutes stable, at the cost of under-counting stragglers older than 30 minutes unless reconciled separately with Finance.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live shopper numbers under 30s | Met | Normal traffic reached analytics in 0.85s median, 10.0s worst |
| Exact, duplicate-safe purchases | Proven (Yes) | Re-sending an afternoon's files under new names left purchase and scoreboard totals unchanged |
| Crash & metric-change recovery | Proven | Recovered from a forced shutdown and from a scoreboard revenue change with exact counts and no skipped new files |
| Live promotion scoreboard | Working | Category views, cart adds, purchases, and purchase revenue update by the minute |
| Freshness alert | Proven | Fired once on breach, suppressed repeats, and cleared on recovery |
| Improvement beyond the brief | Built | Added a bad-data health summary grouping rejected rows by reason and minute |

## What I recommend

- **Re-upload risk: No.** Every event carries a unique identifier enforced by the database, and category totals update only for genuinely new events. Re-uploading files under new names will not double-count purchases or scoreboard counts.
- **System sizing: Oversized for today.** On ordinary hardware (2 processor cores and 4 GB memory), the system handled today's ~26 events/s, tripled growth (~78/s), and a tripled flash sale (~156/s) under 8 seconds worst-case, holding under 30 seconds up to 2,000 events/s before breaking at 4,000/s. Because row parsing still runs in one process, a simpler continuous loader would handle your current and tripled volume with an **estimated ~80–85% less memory** (my estimate from the headroom I observed; I did not build or measure that loader) unless you plan to adopt a live message queue or exceed ~2,000 events/s.

## What I could not stand behind

- **Finance reconciliation:** Purchase revenue could not be reconciled to Finance because no Finance ledger was supplied.
- **Queue-swap cost:** Swapping folder drops for a message queue was not built or tested in this trial, so its migration effort and latency remain unmeasured.
- **Simpler loader benchmark:** The smaller loader was not built and timed side by side; its memory savings are estimated from observed processor and memory headroom.
- **Local storage & late purchases:** Sub-30-second speed required container-local storage instead of Windows shared folders, and purchases over 30 minutes late remain excluded from live totals.
