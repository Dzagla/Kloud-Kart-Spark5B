#!/usr/bin/env python3
import argparse
import csv
import os
import sys
import time
import uuid
import datetime as dt
from pathlib import Path

from typing import Iterable, Optional


HEADER = [
    "event_id", "event_time", "session_id", "customer_id", "product_id",
    "category", "event_type", "quantity", "unit_price", "currency",
    "device", "city",
]

CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

EVENT_TYPES = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "cart",
    "cart_add": "cart",
    "addtocart": "cart",
    "purchase": "purchase",
    "checkout": "purchase",
}

LATE_THRESHOLD_MINUTES = 30
FUTURE_SKEW_MINUTES = 5


def pg_conn():
    import psycopg
    return psycopg.connect(
        host=os.environ["PGHOST"],
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        connect_timeout=10,
    )


def parse_event_time(value: str) -> Optional[dt.datetime]:
    value = (value or "").strip()
    if not value:
        return None
    try:
        if value.isdigit():
            millis = int(value)
            return dt.datetime.fromtimestamp(millis / 1000, tz=dt.timezone.utc)
    except (ValueError, OverflowError):
        return None
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%z",
        "%d/%m/%Y %H:%M",
    ):
        try:
            parsed = dt.datetime.strptime(value, fmt)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=dt.timezone.utc)
            return parsed.astimezone(dt.timezone.utc)
        except ValueError:
            continue
    return None


def canonical_category(value: str) -> Optional[str]:
    key = (value or "").strip().lower().replace("_", " ")
    key = " ".join(key.split())
    key = key.replace("&", "and")
    if "phone" in key and "accessor" in key:
        return "Phones and Accessories"
    if "appliance" in key:
        return "Appliances"
    if "fashion" in key:
        return "Fashion"
    if "grocer" in key:
        return "Groceries"
    return None


def canonical_event_type(value: str) -> Optional[str]:
    key = (value or "").strip().lower().replace("_", "_").replace("-", "_")
    key = "".join(ch for ch in key if ch.isalnum() or ch == "_")
    return EVENT_TYPES.get(key)


def parse_price(value: str, currency: str) -> Optional[tuple[object, str]]:
    text = (value or "").strip()
    try:
        if text.endswith("%"):
            return None
        normalized = text.replace("GHS", "").replace("GHp", "").replace(",", "").strip()
        price = float(normalized)
        if not (price >= 0):
            return None
        curr = (currency or "").strip().upper()
        if curr == "GHP":
            price = price / 100.0
            curr = "GHS"
        elif curr:
            curr = "GHS"
        else:
            curr = "GHS"
        return f"{price:.2f}", curr
    except (ValueError, OverflowError):
        return None


def parse_row(raw_text: str, source_file: str, landing_time) -> tuple[Optional[list], Optional[str]]:
    if not raw_text.strip():
        return None, "blank_row"
    if raw_text.startswith("event_id,") or raw_text.startswith("event_id"):
        return None, "header"
    try:
        fields = next(csv.reader([raw_text]))
    except csv.Error as exc:
        return None, f"csv_error:{exc}"

    if len(fields) < 12:
        return None, f"short_row:{len(fields)}"

    event_id, event_time, session_id, customer_id, product_id, category, event_type, \
        quantity, unit_price, currency, device, city = fields[:12]

    event_id = event_id.strip()
    if not event_id or not event_id.startswith("e-"):
        return None, "invalid_event_id"

    parsed_time = parse_event_time(event_time)
    if parsed_time is None:
        return None, "invalid_event_time"

    reference_time = landing_time or dt.datetime.now(dt.timezone.utc)
    if parsed_time - reference_time > dt.timedelta(minutes=FUTURE_SKEW_MINUTES):
        return None, f"future_timestamp:{int((parsed_time - reference_time).total_seconds() // 60)}m"
    age = reference_time - parsed_time
    if age > dt.timedelta(minutes=LATE_THRESHOLD_MINUTES):
        return None, f"too_late:{int(age.total_seconds() / 60)}m"

    canonical_category_value = canonical_category(category)
    if canonical_category_value is None:
        return None, "invalid_category"

    canonical_event_type_value = canonical_event_type(event_type)
    if canonical_event_type_value is None:
        return None, "invalid_event_type"

    try:
        product_id_value = int(product_id)
    except ValueError:
        return None, "invalid_product_id"
    if not (9001 <= product_id_value <= 9030):
        return None, "unknown_product_id"

    try:
        quantity_value = int(quantity)
    except ValueError:
        return None, "invalid_quantity"
    if quantity_value <= 0:
        return None, "invalid_quantity"

    parsed_price = parse_price(unit_price, currency)
    if parsed_price is None:
        return None, "invalid_unit_price"
    price_value, currency_value = parsed_price

    return [
        event_id,
        parsed_time.isoformat(),
        session_id.strip() or None,
        customer_id.strip() or None,
        product_id_value,
        canonical_category_value,
        canonical_event_type_value,
        quantity_value,
        price_value,
        currency_value,
        device.strip() or None,
        city.strip() or None,
        source_file,
        landing_time.isoformat() if landing_time else None,
    ], None


def _ensure_checkpoint_run_id(checkpoint_dir: str) -> str:
    cp_path = Path(checkpoint_dir)
    cp_path.mkdir(parents=True, exist_ok=True)
    run_id_file = cp_path / ".kloudkart_run_id"
    if run_id_file.exists():
        value = run_id_file.read_text(encoding="utf-8").strip()
        if value:
            return value
    value = uuid.uuid4().hex[:12]
    run_id_file.write_text(value, encoding="utf-8")
    return value


def process_stream_batch(batch_df, batch_id: int, run_id: str):
    import psycopg

    rows = batch_df.select("value", "_source_file").collect()
    if not rows:
        return

    source_files = sorted({
        os.path.basename(row["_source_file"].split("?")[0].replace("file://", ""))
        for row in rows
    })
    batch_file = source_files[0] if len(source_files) == 1 else f"multi:{','.join(source_files)}"

    landing_dir = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
    landed_times = []
    for source_file in source_files:
        full_path = os.path.join(landing_dir, source_file)
        if os.path.exists(full_path):
            landed_times.append(
                dt.datetime.fromtimestamp(
                    os.path.getmtime(full_path), tz=dt.timezone.utc
                )
            )
    landed_at = min(landed_times) if landed_times else None

    valid_rows = []
    quarantine_rows = []
    header_rows = 0
    for row in rows:
        raw_text = row["value"]
        source_file = os.path.basename(row["_source_file"].split("?")[0].replace("file://", ""))
        row_landed_at = landed_at
        row_path = os.path.join(landing_dir, source_file)
        if os.path.exists(row_path):
            row_landed_at = dt.datetime.fromtimestamp(
                os.path.getmtime(row_path), tz=dt.timezone.utc
            )
        parsed, reason = parse_row(raw_text, source_file, row_landed_at)
        if reason == "header":
            header_rows += 1
        elif reason:
            quarantine_rows.append((
                raw_text,
                source_file,
                reason,
                row_landed_at.isoformat() if row_landed_at else None,
            ))
        else:
            valid_rows.append(parsed)

    conn = pg_conn()
    try:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO processed_batches
                        (run_id, batch_id, batch_file, landed_at, queryable_at, raw_lines,
                         valid_rows, quarantine_rows, duplicate_rows)
                    VALUES (%s, %s, %s, %s, clock_timestamp(), %s, %s, %s, %s)
                    ON CONFLICT (run_id, batch_id) DO NOTHING
                    """,
                    (
                        run_id,
                        batch_id,
                        batch_file,
                        landed_at,
                        len(rows),
                        len(valid_rows),
                        len(quarantine_rows),
                        0,
                    ),
                )
                if cur.rowcount == 0:
                    return

                cur.execute("CREATE TEMP TABLE staging_raw (LIKE raw_events INCLUDING DEFAULTS)")
                cur.execute(
                    "CREATE TEMP TABLE inserted_events "
                    "(event_id TEXT, event_time TIMESTAMPTZ, category TEXT, "
                    "event_type TEXT, quantity INTEGER, unit_price NUMERIC)"
                )

                if valid_rows:
                    with cur.copy(
                        "COPY staging_raw "
                        "(event_id,event_time,session_id,customer_id,product_id,category,"
                        "event_type,quantity,unit_price,currency,device,city,source_file,landing_time) "
                        "FROM STDIN"
                    ) as copy:
                        for item in valid_rows:
                            copy.write_row(item)

                cur.execute(
                    """
                    WITH inserted AS (
                        INSERT INTO raw_events
                            (event_id,event_time,session_id,customer_id,product_id,category,
                             event_type,quantity,unit_price,currency,device,city,source_file,landing_time)
                        SELECT DISTINCT ON (event_id)
                            event_id,event_time,session_id,customer_id,product_id,category,
                            event_type,quantity,unit_price,currency,device,city,source_file,landing_time
                        FROM staging_raw
                        ORDER BY event_id, source_file
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id,event_time,category,event_type,quantity,unit_price
                    )
                    INSERT INTO inserted_events
                        (event_id,event_time,category,event_type,quantity,unit_price)
                    SELECT event_id,event_time,category,event_type,quantity,unit_price
                    FROM inserted
                    """
                )
                cur.execute("SELECT count(*) FROM inserted_events")
                inserted_count = cur.fetchone()[0]

                cur.execute(
                    """
                    INSERT INTO scoreboard
                        (category,event_type,minute_start,event_count,purchase_revenue)
                    SELECT
                        category,
                        event_type,
                        date_trunc('minute',event_time),
                        count(*),
                        COALESCE(sum(
                            CASE WHEN event_type='purchase'
                            THEN quantity * unit_price ELSE 0 END
                        ),0)
                    FROM inserted_events
                    GROUP BY category,event_type,date_trunc('minute',event_time)
                    ON CONFLICT (category,event_type,minute_start)
                    DO UPDATE SET
                        event_count = scoreboard.event_count + EXCLUDED.event_count,
                        purchase_revenue = scoreboard.purchase_revenue + EXCLUDED.purchase_revenue,
                        ingest_time = NOW()
                    """
                )

                if quarantine_rows:
                    with cur.copy(
                        "COPY quarantine (raw_text,source_file,reason,landing_time) FROM STDIN"
                    ) as copy:
                        for item in quarantine_rows:
                            copy.write_row(item)

                duplicates = len(valid_rows) - inserted_count
                cur.execute("DROP TABLE IF EXISTS staging_raw")
                cur.execute("DROP TABLE IF EXISTS inserted_events")
                cur.execute(
                    """
                    UPDATE processed_batches
                    SET duplicate_rows = %s,
                        queryable_at = clock_timestamp()
                    WHERE run_id = %s AND batch_id = %s
                    """,
                    (max(0, duplicates), run_id, batch_id),
                )
        conn.commit()
    finally:
        conn.close()

    print(
        f"run={run_id} batch={batch_id} file={batch_file} lines={len(rows)} "
        f"headers={header_rows} valid={len(valid_rows)} "
        f"quarantined={len(quarantine_rows)} inserted={inserted_count}",
        flush=True,
    )


def stream_command(args):
    import fcntl

    landing_dir = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
    checkpoint_dir = (
        args.checkpoint_dir
        or os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
    )
    run_id = _ensure_checkpoint_run_id(checkpoint_dir)

    lock_path = Path(checkpoint_dir) / ".stream.lock"
    lock_fh = lock_path.open("w", encoding="utf-8")
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_fh.close()
        print(
            f"ERROR: another stream already holds {lock_path}; refusing concurrent start.",
            file=sys.stderr,
            flush=True,
        )
        return 1
    lock_fh.write(f"pid={os.getpid()} run_id={run_id}\n")
    lock_fh.flush()

    from pyspark.sql import SparkSession
    from pyspark.sql.functions import input_file_name

    spark = (
        SparkSession.builder.appName("KloudKart-Shopper-Events")
        .config("spark.sql.streaming.stateStore.maintenanceInterval", "60")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stream = (
        spark.readStream.format("text")
        .option("pathGlobFilter", "events_*.csv")
        .option("recursiveFileLookup", "false")
        .option("maxFilesPerTrigger", str(args.max_files_per_trigger))
        .load(landing_dir)
        .withColumn("_source_file", input_file_name())
    )

    try:
        query = (
            stream.writeStream
            .foreachBatch(lambda df, bid: process_stream_batch(df, bid, run_id))
            .option("checkpointLocation", checkpoint_dir)
            .trigger(processingTime=f"{args.trigger_seconds} seconds")
            .start()
        )
        print(
            f"Streaming started: run_id={run_id} landing={landing_dir} checkpoint={checkpoint_dir} "
            f"trigger={args.trigger_seconds}s maxFiles={args.max_files_per_trigger}",
            flush=True,
        )
        query.awaitTermination()
    finally:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        lock_fh.close()


def migrate_scoreboard_command(args):
    conn = pg_conn()
    try:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "ALTER TABLE scoreboard "
                    "ADD COLUMN IF NOT EXISTS purchase_revenue NUMERIC(18,2)"
                )
                cur.execute(
                    "ALTER TABLE scoreboard "
                    "ALTER COLUMN purchase_revenue SET DEFAULT 0"
                )
                cur.execute(
                    "UPDATE scoreboard "
                    "SET purchase_revenue=0 "
                    "WHERE purchase_revenue IS NULL"
                )
                cur.execute(
                    "ALTER TABLE scoreboard "
                    "ALTER COLUMN purchase_revenue SET NOT NULL"
                )

                cur.execute(
                    "CREATE TABLE IF NOT EXISTS scoreboard_before_drill2 "
                    "(LIKE scoreboard INCLUDING ALL)"
                )
                cur.execute(
                    "TRUNCATE TABLE scoreboard_before_drill2"
                )
                cur.execute(
                    "INSERT INTO scoreboard_before_drill2 "
                    "(category,event_type,minute_start,event_count,"
                    "purchase_revenue,ingest_time) "
                    "SELECT category,event_type,minute_start,event_count,"
                    "COALESCE(purchase_revenue,0),ingest_time "
                    "FROM scoreboard"
                )

                cur.execute(
                    "SELECT count(*),coalesce(sum(event_count),0) "
                    "FROM scoreboard_before_drill2"
                )
                old_rows, old_events = cur.fetchone()

                cur.execute("TRUNCATE TABLE scoreboard")
                cur.execute(
                    """
                    INSERT INTO scoreboard
                        (category,event_type,minute_start,event_count,purchase_revenue)
                    SELECT
                        category,
                        event_type,
                        date_trunc('minute',event_time),
                        count(*),
                        COALESCE(sum(
                            CASE WHEN event_type='purchase'
                            THEN quantity * unit_price ELSE 0 END
                        ),0)
                    FROM raw_events
                    GROUP BY category,event_type,date_trunc('minute',event_time)
                    """
                )

                cur.execute(
                    "SELECT count(*),coalesce(sum(event_count),0) "
                    "FROM scoreboard"
                )
                new_rows, new_events = cur.fetchone()
    finally:
        conn.close()

    print(
        f"DRILL2 MIGRATION OK old_rows={old_rows} old_events={old_events} "
        f"new_rows={new_rows} new_events={new_events}",
        flush=True,
    )
    if int(old_events) != int(new_events):
        print("DRILL2 MIGRATION FAILED: event totals differ", file=sys.stderr)
        return 1
    return 0


def reconcile_command(args):
    landing_dir = Path(os.environ.get("LANDING_DIR", "./landing"))
    files = sorted(landing_dir.glob("events_*.csv"))

    lines_read = 0
    headers = 0
    valid = 0
    quarantined = {}
    distinct_keys = set()
    duplicate_keys = 0

    for path in files:
        landed_at = dt.datetime.fromtimestamp(path.stat().st_mtime, tz=dt.timezone.utc)
        with path.open("r", encoding="utf-8", newline="") as handle:
            for raw_text in handle:
                raw_text = raw_text.rstrip("\r\n")
                lines_read += 1
                parsed, reason = parse_row(raw_text, path.name, landed_at)
                if reason == "header":
                    headers += 1
                    continue
                if reason:
                    quarantined[reason] = quarantined.get(reason, 0) + 1
                    continue
                valid += 1
                key = parsed[0]
                if key in distinct_keys:
                    duplicate_keys += 1
                else:
                    distinct_keys.add(key)

    conn = pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM raw_events")
            raw_in_db = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM quarantine")
            quarantine_in_db = cur.fetchone()[0]
            cur.execute(
                """
                SELECT r.category,r.event_type,date_trunc('minute',r.event_time),
                       count(*),
                       COALESCE(sum(
                           CASE WHEN r.event_type='purchase'
                           THEN r.quantity*r.unit_price ELSE 0 END
                       ),0)
                FROM raw_events r
                GROUP BY r.category,r.event_type,date_trunc('minute',r.event_time)
                EXCEPT
                SELECT category,event_type,minute_start,event_count,
                       purchase_revenue
                FROM scoreboard
                """
            )
            missing_scoreboard = cur.fetchall()
            cur.execute(
                """
                SELECT category,event_type,minute_start,event_count,
                       purchase_revenue
                FROM scoreboard
                EXCEPT
                SELECT r.category,r.event_type,date_trunc('minute',r.event_time),
                       count(*),
                       COALESCE(sum(
                           CASE WHEN r.event_type='purchase'
                           THEN r.quantity*r.unit_price ELSE 0 END
                       ),0)
                FROM raw_events r
                GROUP BY r.category,r.event_type,date_trunc('minute',r.event_time)
                """
            )
            extra_scoreboard = cur.fetchall()
    finally:
        conn.close()

    print(f"files={len(files)} lines_read={lines_read} headers={headers}")
    print(f"valid_feed_rows={valid} distinct_keys={len(distinct_keys)} duplicate_keys={duplicate_keys}")
    print(f"quarantine_feed_rows={sum(quarantined.values())}")
    for reason, count in sorted(quarantined.items()):
        print(f"  {reason}={count}")
    print(f"raw_events_in_db={raw_in_db}")
    print(f"quarantine_in_db={quarantine_in_db}")
    print(f"scoreboard_missing_or_short={len(missing_scoreboard)}")
    print(f"scoreboard_extra_or_long={len(extra_scoreboard)}")
    if raw_in_db != len(distinct_keys):
        print("RECONCILIATION FAILED: raw event count differs", file=sys.stderr)
        return 1
    if missing_scoreboard or extra_scoreboard:
        print("RECONCILIATION FAILED: scoreboard differs", file=sys.stderr)
        return 1
    print("RECONCILIATION OK")
    return 0


def _send_alert_email(smtp_host: str, smtp_port: int, sender: str, recipient: str, subject: str, body: str):
    import smtplib
    from email.message import EmailMessage

    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = recipient
    msg["Subject"] = subject
    msg.set_content(body)
    with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as client:
        client.send_message(msg)


def _check_freshness_once(args) -> bool:
    conn = pg_conn()
    state_path = Path(args.state_file)
    landing_dir = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT batch_file, landed_at, queryable_at,
                       EXTRACT(EPOCH FROM (queryable_at - landed_at))
                FROM processed_batches
                WHERE landed_at IS NOT NULL
                ORDER BY queryable_at DESC, batch_id DESC
                LIMIT 1
                """
            )
            newest = cur.fetchone()
            cur.execute("SELECT batch_file FROM processed_batches")
            processed_batch_files = [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

    processed_names = set()
    for bf in processed_batch_files:
        if bf.startswith("multi:"):
            processed_names.update(bf[len("multi:"):].split(","))
        else:
            processed_names.add(bf)

    now = dt.datetime.now(dt.timezone.utc)
    oldest_pending_file = None
    oldest_pending_age_s = 0.0
    pending_count = 0
    if landing_dir.exists():
        for path in sorted(landing_dir.glob("events_*.csv")):
            if path.name not in processed_names:
                pending_count += 1
                mtime = dt.datetime.fromtimestamp(path.stat().st_mtime, tz=dt.timezone.utc)
                age_s = max(0.0, (now - mtime).total_seconds())
                if age_s >= oldest_pending_age_s:
                    oldest_pending_age_s = age_s
                    oldest_pending_file = path.name

    batch_latency_s = float(newest[3] or 0.0) if newest else None
    batch_file = newest[0] if newest else None
    last_queryable_at = newest[2] if newest else None

    if batch_latency_s is None and pending_count == 0:
        print(f"{now.isoformat()} freshness=UNKNOWN no batches processed and no pending files", flush=True)
        return False

    # Avoid staying stuck in BREACH indefinitely after a single slow batch if the backlog
    # is fully drained (pending_count == 0) and the feed has been quiet past idle_clear_seconds.
    recent_batch_lag_s = batch_latency_s or 0.0
    if pending_count == 0 and last_queryable_at is not None:
        if (now - last_queryable_at).total_seconds() > args.idle_clear_seconds:
            recent_batch_lag_s = 0.0

    effective_lag_s = max(recent_batch_lag_s, oldest_pending_age_s)
    breached = effective_lag_s > args.threshold_seconds
    warning = (not breached) and (effective_lag_s > args.warning_seconds)
    status = "BREACH" if breached else ("WARNING" if warning else "CLEAR")
    lag_source = (
        f"pending_file={oldest_pending_file} pending_count={pending_count} pending_age={oldest_pending_age_s:.3f}s"
        if oldest_pending_age_s > recent_batch_lag_s
        else f"file={batch_file}"
    )
    print(
        f"{now.isoformat()} freshness={status} landed_to_queryable={effective_lag_s:.3f}s "
        f"(last_batch={f'{batch_latency_s:.3f}s' if batch_latency_s is not None else 'none'}, "
        f"pending_files={pending_count}, oldest_pending={oldest_pending_age_s:.3f}s) "
        f"warning={args.warning_seconds}s threshold={args.threshold_seconds}s {lag_source}",
        flush=True,
    )

    previous = state_path.read_text(encoding="utf-8").strip() if state_path.exists() else "CLEAR"
    state_path.parent.mkdir(parents=True, exist_ok=True)

    smtp_host = args.smtp_host or os.environ.get("ALERT_SMTP_HOST", "")
    if breached and previous != "BREACH":
        state_path.write_text("BREACH", encoding="utf-8")
        print("ALERT FIRING: freshness exceeded target", flush=True)
        if smtp_host:
            subject = f"[FIRING] Kloud Kart freshness breach ({effective_lag_s:.1f}s > {args.threshold_seconds:.0f}s)"
            body = (
                f"Time: {now.isoformat()}\n"
                f"Status: FIRING\n"
                f"Measured lag: {effective_lag_s:.3f}s (threshold: {args.threshold_seconds}s)\n"
                f"Pending files: {pending_count} (oldest: {oldest_pending_file or 'none'}, {oldest_pending_age_s:.3f}s)\n"
                f"Last committed batch: {batch_file or 'none'} ({f'{batch_latency_s:.3f}s' if batch_latency_s is not None else 'n/a'})\n"
                f"First response: Check Spark stream & PostgreSQL per runbook.md.\n"
            )
            _send_alert_email(smtp_host, args.smtp_port, args.alert_from, args.alert_to, subject, body)
            print(f"ALERT EMAIL SENT to {args.alert_to} via {smtp_host}:{args.smtp_port}", flush=True)
    elif not breached and previous == "BREACH":
        state_path.write_text("CLEAR", encoding="utf-8")
        print("ALERT CLEAR: freshness returned to target", flush=True)
        if smtp_host:
            subject = f"[CLEAR] Kloud Kart freshness recovered ({effective_lag_s:.1f}s <= {args.threshold_seconds:.0f}s)"
            body = (
                f"Time: {now.isoformat()}\n"
                f"Status: CLEAR\n"
                f"Measured lag: {effective_lag_s:.3f}s (threshold: {args.threshold_seconds}s)\n"
                f"Pending files: {pending_count}\n"
                f"Last committed batch: {batch_file or 'none'}\n"
            )
            _send_alert_email(smtp_host, args.smtp_port, args.alert_from, args.alert_to, subject, body)
            print(f"CLEAR EMAIL SENT to {args.alert_to} via {smtp_host}:{args.smtp_port}", flush=True)
    elif not breached:
        state_path.write_text("CLEAR", encoding="utf-8")

    return breached


def alert_command(args):
    if args.interval_seconds <= 0:
        breached = _check_freshness_once(args)
        return 1 if breached else 0

    checks = 0
    last_breached = False
    while args.max_checks <= 0 or checks < args.max_checks:
        last_breached = _check_freshness_once(args)
        checks += 1
        if args.max_checks > 0 and checks >= args.max_checks:
            break
        time.sleep(args.interval_seconds)
    return 1 if last_breached else 0


def quarantine_health_command(args):
    conn = pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT reason_class, sum(quarantine_count) AS total_rows,
                       sum(affected_files) AS file_mentions,
                       max(latest_ingest_time) AS latest_seen
                FROM quarantine_health
                GROUP BY reason_class
                ORDER BY total_rows DESC
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    print(f"quarantine_classes={len(rows)}", flush=True)
    for reason_class, total_rows, file_mentions, latest_seen in rows:
        print(
            f"  {reason_class}: rows={total_rows} files={file_mentions} latest={latest_seen}",
            flush=True,
        )
    return 0


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    stream = sub.add_parser("stream")
    stream.add_argument("--trigger-seconds", type=int, default=1)
    stream.add_argument("--max-files-per-trigger", type=int, default=1)
    stream.add_argument(
        "--checkpoint-dir",
        default=None,
        help="New or existing Spark checkpoint directory",
    )
    stream.set_defaults(func=stream_command)

    reconcile = sub.add_parser("reconcile")
    reconcile.set_defaults(func=reconcile_command)

    migrate = sub.add_parser("migrate-scoreboard")
    migrate.set_defaults(func=migrate_scoreboard_command)

    alert = sub.add_parser("alert")
    alert.add_argument("--threshold-seconds", type=float, default=30.0)
    alert.add_argument("--warning-seconds", type=float, default=20.0)
    alert.add_argument("--idle-clear-seconds", type=float, default=60.0)
    alert.add_argument(
        "--state-file",
        default="/opt/kloudkart/checkpoints/freshness_alert_state",
    )
    alert.add_argument("--interval-seconds", type=float, default=0.0)
    alert.add_argument("--max-checks", type=int, default=0)
    alert.add_argument("--smtp-host", default=None)
    alert.add_argument("--smtp-port", type=int, default=1025)
    alert.add_argument("--alert-from", default="alerts@kloudkart.local")
    alert.add_argument("--alert-to", default="ops-oncall@kloudkart.local")
    alert.set_defaults(func=alert_command)

    qhealth = sub.add_parser("quarantine-health")
    qhealth.set_defaults(func=quarantine_health_command)

    args = parser.parse_args()
    try:
        return args.func(args)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
