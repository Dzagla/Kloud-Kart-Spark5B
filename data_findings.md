# Data findings — Kloud Kart

## Summary

The feed is not clean enough for direct counting. The main risks are duplicate shopper rows, invalid or inconsistent event fields, late events, malformed rows, and header or row-shape anomalies. The pipeline quarantines bad records instead of dropping or crashing and uses the event ID as the stable business key.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Lines read | 15,832 | — | 200 captured CSV files (`cohort_1`) |
| Header lines | 193 | -193 | Header metadata lines (7 files omitted the header) |
| Data rows examined | 15,639 | — | Physical lines minus headers |
| Quarantine rows | 399 | -399 | Invalid fields, truncated rows, or >30 min late |
| Parsed valid rows | 15,240 | — | Valid rows passing schema, domain, and lateness rules |
| Duplicate appearances | 176 | -176 | Duplicate `event_id` rows within/across files |
| Distinct event keys | 15,064 | — | Unique rows inserted into `raw_events` and `scoreboard` |

Reconciliation check on the 200-file sample: `15,832` lines read = `193` headers + `399` quarantined + `176` duplicate appearances + `15,064` distinct inserted events.

## Findings, ranked by risk

### F-01: Repeated event IDs — Severity: Critical

- **What it is:** The feed repeats event IDs within and across files, including re-send patterns and replay-style copies.
- **How I detected it:** 15,240 parsed rows contained 15,064 distinct event IDs; 176 rows were duplicate appearances.
- **Scale:** 176 duplicate appearances in the 200-file sample.
- **Effect on the client's number:** An append-only raw table or count applied to the whole batch would inflate purchases and category totals.
- **What I did about it:** The raw table has `event_id` as a primary key. A batch transaction inserts only rows absent under that key, and the scoreboard advances only for returned newly inserted rows.
- **Residual risk:** Duplicate records with a new event ID but identical all other fields cannot be inferred and would remain a separate event.

### F-02: Out-of-order and very late event timestamps — Severity: Critical

- **What it is:** Events can arrive after their event time, including 2 to 24 minutes late (normal network lag) and 2 to 30 hours late (delayed backfills).
- **How I detected it:** Parsed `event_time` was compared against each file's landing time (`mtime`). Records older than 30 minutes are quarantined by the late-data rule.
- **Scale:** 64 rows in the 200-file sample (`399` total quarantined rows minus `335` schema/domain defects).
- **Effect on the client's number:** Applying the event minute directly without a bound would let hours-old events silently rewrite closed historical scoreboard minutes.
- **What I did about it:** A 30-minute late threshold is enforced from file landing time. Events within 30 minutes update their event-time minute; events beyond 30 minutes go to `quarantine` with `too_late:<N>m`.
- **Residual risk:** Late events may arrive in files out of filename or creation order; this threshold is explicit and auditable.

### F-03: Invalid quantities — Severity: High

- **What it is:** Quantities include zero and negative values.
- **How I detected it:** 81 valid-location rows failed integer or positive-quantity checks.
- **Scale:** 81 rows.
- **Effect on the client's number:** Negative or zero quantities can undercount or distort purchase quantity totals.
- **What I did about it:** Quantities must be integers greater than zero.
- **Residual risk:** A quantity of one is valid for views, while cart and purchase quantities may still need Finance validation.

### F-04: Unknown or malformed product IDs — Severity: High

- **What it is:** Product IDs include blank values and unexplained 50,000–59,999 ranges.
- **How I detected it:** 59 invalid product IDs and 50 unknown product IDs were found.
- **Scale:** 109 rows across the two classes.
- **Effect on the client's number:** Malformed products cannot safely join to product or category data.
- **What I did about it:** IDs must be integers in the known catalogue range.
- **Residual risk:** A future valid catalogue ID outside the catalogued range would need a catalogue refresh.

### F-05: Invalid or inconsistent prices — Severity: High

- **What it is:** Some unit prices are blank or text sentinels (`N/A`, `null`, `%` suffixes), while valid prices appear in mixed formats (`GHS 240.00`, comma-formatted `1,240.00`, or pesewas in `GHp`).
- **How I detected it:** 57 unparseable unit-price rows were quarantined in the 200-file sample; valid `GHp` and `GHS`/comma-formatted rows were normalized.
- **Scale:** 57 invalid rows quarantined in the 200-file sample.
- **Effect on the client's number:** Unconverted `GHp` values would overstate purchase revenue by 100x, and text sentinels would crash numeric casts.
- **What I did about it:** Valid `GHp` values are divided by 100 to `GHS`, `GHS`/comma formatting is stripped and parsed, and unparseable values are quarantined.
- **Residual risk:** The pipeline validates numeric values but cannot independently establish Finance's catalogue price.

### F-06: Invalid event timestamps — Severity: Medium

- **What it is:** Some event time fields are blank or use impossible or placeholder values.
- **How I detected it:** 48 rows failed all supported timestamp formats.
- **Scale:** 48 rows.
- **Effect on the client's number:** The event cannot be placed safely in the scoreboard minute.
- **What I did about it:** Invalid timestamps are quarantined.
- **Residual risk:** New undocumented timestamp formats need an explicit format update.

### F-07: Truncated rows and header anomalies — Severity: Medium

- **What it is:** Some rows contain too few columns; ~2% of files omit the header, and extra-column (`ab_variant`) variants occur.
- **How I detected it:** 193 header lines (meaning 7 of 200 files omitted headers) and 40 truncated rows (<12 fields) were found.
- **Scale:** 193 headers, 40 truncated rows.
- **Effect on the client's number:** Position-based parsing or schema inference can lose fields or misalign columns, and headerless files would lose their first data row if a header were assumed.
- **What I did about it:** Header lines (`event_id,...`) are skipped explicitly by content rather than line position. Lines shorter than 12 CSV fields are quarantined (`short_row:<N>`). Parsing uses Python's `csv.reader` and keeps the first 12 fields.
- **Residual risk:** Unescaped malformed quoting could evade the CSV parser.

### F-08: Missing `session_id` on a small share of events — Severity: Low

- **What it is:** Roughly 0.4% of rows arrive with a blank `session_id`.
- **How I detected it:** Profiling the `session_id` column showed empty strings alongside valid `s-...` identifiers.
- **Scale:** ~0.4% of events across captures.
- **Effect on the client's number:** No impact on category counts or revenue, because `event_id` is the business key; only session-level funnel grouping would miss those rows if assumed non-null.
- **What I did about it:** Blank `session_id` values are stored as `NULL` in `raw_events` without dropping the event.
- **Residual risk:** Future session-funnel queries must account for `NULL` sessions.

### F-09: Future-dated event timestamps (defensive check) — Severity: Low

- **What it is:** Events whose `event_time` is far ahead of the file landing time (`> 5` minutes in the future).
- **How I detected it:** Checked timestamp deltas (`parsed_time - landing_time`) across the 200-file `cohort_1` sample and checked `parse_row` bounds.
- **Scale:** `0` valid rows in the 200-file sample exceeded `+5 minutes` (only unparseable placeholder strings like `2026-13-45 99:99:99` appeared, which were caught under `F-06`).
- **Effect on the client's number:** Without an upper bound, a clock-skewed or future-dated row would pass the lateness check (`age < 0`) and create future-minute buckets on the live scoreboard.
- **What I did about it:** Added a `+5 minute` future-timestamp guard in `jobs/pipeline.py` (`parse_row`), routing anything further ahead to `quarantine` with `future_timestamp:<N>m`.
- **Residual risk:** Legitimate client clock skew larger than 5 minutes ahead of server landing time would be quarantined.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Blank `customer_id` (~42% of sessions) | Looks like missing user tracking | Guest shoppers browse and buy without logging in; stored as `NULL` and counted normally |
| Quoted comma in `city` (`"Accra, Greater Accra"`) | Naive `split(",")` shifts `city` and breaks column count | Proper CSV parsing (`csv.reader`) keeps all 12 columns aligned |
| Category spelling variants | Case, spacing, plural, or missing words differ | They normalize to the four known categories |
| Event spelling variants | View, cart, and purchase use multiple words | They normalize to `view`, `cart`, and `purchase` |
| Epoch-millisecond timestamps | They are numeric rather than an ISO date | They are valid timestamps and converted to UTC |
| Extra CSV column (`ab_variant`) | Header variants include an extra field | It is an explanatory variant and does not change the first 12 fields |

## Could not verify

Purchase revenue could not be reconciled to Finance because this lab feed contains no submitted Finance ledger. The pipeline was reconciled against the feed and raw-table scoreboard instead.
