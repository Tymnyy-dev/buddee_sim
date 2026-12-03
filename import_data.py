#!/usr/bin/env python3
"""Stream Buddee CSV data into PostgreSQL using psql COPY."""

import argparse
import csv
from pathlib import Path
import re
import shlex
import subprocess
import sys


# PostgreSQL timestamps preserve the local wall-clock time supplied by Buddee.
TABLES = {
    "shifts": """
        shift_id bigint, driver_id bigint, shift_start timestamp,
        shift_end timestamp, rides integer, earnings integer
    """,
    "orders": """
        order_id bigint, created_ts timestamp, from_zone text, to_zone text,
        trip_distance_m integer, trip_duration_s integer, passenger_price integer,
        recommended_price integer, status text, final_price integer, cancel_ts timestamp
    """,
    "feed_snapshots": """
        shift_id bigint, driver_id bigint, ts timestamp, driver_zone text,
        radius_m integer, order_ids bigint[], pickup_m integer[]
    """,
    "smart_notifications": """
        shift_id bigint, driver_id bigint, order_id bigint, sent_ts timestamp,
        reaction_ts timestamp, status text, driver_zone text, price integer,
        pickup_m integer, wave integer
    """,
    "bids": """
        order_id bigint, driver_id bigint, shift_id bigint, bid_ts timestamp,
        source text, bid_price integer, pickup_m integer, pickup_s integer,
        outcome text, accept_ts timestamp, done_ts timestamp
    """,
    "zone_demand": """
        zone text, slot_start timestamp, orders integer, rides integer,
        cancelled_no_driver integer, avg_passenger_price integer,
        drivers_in_feed integer, drivers_with_bids integer
    """,
    "zone_distances": "zone_a text, zone_b text, distance_km double precision",
}
REQUIRED = {
    "orders": {"status", "final_price", "cancel_ts"},
    "feed_snapshots": set(),
    "smart_notifications": {"reaction_ts", "status"},
}
INDEXES = {
    "orders": ("order_id", "from_zone, created_ts"),
    "shifts": ("shift_id", "driver_id, shift_start"),
    "feed_snapshots": ("shift_id, ts, row_id", "driver_zone, ts"),
    "smart_notifications": ("shift_id, sent_ts, row_id", "driver_zone, sent_ts"),
    "bids": ("order_id", "shift_id, bid_ts"),
    "zone_demand": ("zone, slot_start",),
    "zone_distances": ("zone_a, zone_b",),
}

EVENTS = """
    CREATE VIEW replay_events AS
        SELECT 'feed'::text AS event_type, row_id, shift_id, driver_id,
               ts AS event_ts, driver_zone AS zone,
               jsonb_build_object('radius_m', radius_m, 'order_ids', order_ids,
                                  'pickup_m', pickup_m) AS payload
        FROM feed_snapshots
        UNION ALL
        SELECT 'smart_notification', row_id, shift_id, driver_id, sent_ts, driver_zone,
               jsonb_build_object('order_id', order_id, 'price', price,
                                  'pickup_m', pickup_m, 'wave', wave)
        FROM smart_notifications;
"""


def discover(data_dir):
    files = {}
    for table, definition in TABLES.items():
        path = data_dir / f"{table}.csv"
        if not path.is_file():
            if table in REQUIRED:
                raise ValueError(f"Missing required file: {path}")
            continue
        columns = {part.split()[0] for part in definition.split(",")}
        with path.open(encoding="utf-8-sig", newline="") as source:
            header = next(csv.reader(source, strict=True), [])
        missing = columns - set(header) - REQUIRED.get(table, set())
        unknown = set(header) - columns
        if missing or unknown or len(set(header)) != len(header):
            raise ValueError(f"{path}: invalid header (missing={sorted(missing)}, "
                             f"unknown={sorted(unknown)}, columns={header})")
        files[table] = path, header
    return files


def copy_value(value):
    if not value:
        return r"\N"
    return (value.replace("\\", "\\\\").replace("\t", r"\t")
            .replace("\n", r"\n").replace("\r", r"\r"))


def stream_table(output, table, path, header):
    print(f"Importing {path}...", flush=True)
    output.write(f"COPY {table} ({', '.join(header)}) FROM STDIN;\n")
    count = 0
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        if next(reader) != header:
            raise ValueError(f"{path}: header changed during import")
        if table == "feed_snapshots":
            order_col = header.index("order_ids")
            pickup_col = header.index("pickup_m")
        for row in reader:
            if len(row) != len(header):
                raise ValueError(f"{path}:{reader.line_num}: expected {len(header)} fields")
            if table == "feed_snapshots":
                orders, pickups = row[order_col], row[pickup_col]
                if bool(orders) != bool(pickups) or orders.count(";") != pickups.count(";"):
                    raise ValueError(f"{path}:{reader.line_num}: misaligned feed lists")
                row[order_col] = "{" + orders.replace(";", ",") + "}"
                row[pickup_col] = "{" + pickups.replace(";", ",") + "}"
            output.write("\t".join(map(copy_value, row)) + "\n")
            count += 1
    output.write("\\.\n")
    return count


def import_data(command, schema, files, replay_reader=None):
    with subprocess.Popen(
        [*command, "-X", "-v", "ON_ERROR_STOP=1", "-f", "-"],
        stdin=subprocess.PIPE, text=True, encoding="utf-8", bufsize=1024 * 1024,
    ) as process:
        counts = {}
        try:
            with process.stdin as output:
                output.write(f'BEGIN;\nCREATE SCHEMA "{schema}";\n'
                             f'SET LOCAL search_path TO "{schema}", pg_catalog;\n'
                             "SET LOCAL datestyle TO 'ISO, YMD';\n")
                for table, definition in TABLES.items():
                    output.write(f"CREATE TABLE {table} ("
                                 f"row_id bigint GENERATED ALWAYS AS IDENTITY, {definition});\n")
                    if table in files:
                        counts[table] = stream_table(output, table, *files[table])
                if "shifts" not in files:
                    output.write("""
                        INSERT INTO shifts (shift_id, driver_id, shift_start, shift_end)
                        SELECT shift_id, driver_id, min(ts), max(ts)
                        FROM (
                            SELECT shift_id, driver_id, ts FROM feed_snapshots
                            UNION ALL
                            SELECT shift_id, driver_id, sent_ts FROM smart_notifications
                        ) events
                        WHERE isfinite(ts)
                        GROUP BY shift_id, driver_id;
                    """)
                for table, indexes in INDEXES.items():
                    for columns in indexes:
                        output.write(f"CREATE INDEX ON {table} ({columns});\n")
                    output.write(f"ANALYZE {table};\n")
                output.write(EVENTS)
                if replay_reader:
                    output.write("""
                        DO $$
                        BEGIN
                          IF NOT EXISTS (SELECT 1 FROM orders WHERE isfinite(created_ts)) THEN
                            RAISE EXCEPTION 'orders.csv: no orders with a valid creation timestamp';
                          END IF;
                          IF EXISTS (SELECT 1 FROM orders WHERE NOT isfinite(created_ts)) THEN
                            RAISE EXCEPTION 'orders.csv: infinite creation timestamp';
                          END IF;
                        END $$;
                    """)
                    output.write(f'GRANT USAGE ON SCHEMA "{schema}" TO "{replay_reader}";\n'
                                 f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{replay_reader}";\n')
                output.write("\nCOMMIT;\n")
        except BrokenPipeError as error:
            process.wait()
            raise RuntimeError("psql closed the input. See the PostgreSQL or Docker error above.") from error
        if process.wait() != 0:
            raise RuntimeError("psql failed. See the PostgreSQL or Docker error above.")
    return counts


def main():
    project_dir = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=project_dir / "data")
    parser.add_argument("--schema", default="buddee")
    parser.add_argument("--psql-command", default=shlex.join([
        "docker", "compose", "--project-directory", str(project_dir),
        "exec", "-T", "postgres", "sh", "-ec",
        'PGPASSWORD="$SIM_DB_PASSWORD" exec psql -h 127.0.0.1 -U "$SIM_DB_USER" -d buddee_sim',
    ]), help="psql invocation, with connection options if needed")
    parser.add_argument("--replay-reader", help="Grant read access and validate a complete replay dataset")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", args.schema):
        parser.error("--schema must be a lowercase PostgreSQL identifier of at most 63 characters")
    try:
        command = shlex.split(args.psql_command)
        if not command:
            raise ValueError("--psql-command is empty")
        files = discover(args.data_dir)
        if args.replay_reader:
            if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", args.replay_reader):
                raise ValueError("Invalid replay reader role")
            # A full dataset has every table; the final bundle has only the
            # three files in REQUIRED, and the other tables stay empty.
            expected = set(REQUIRED) if files.keys() == REQUIRED.keys() else set(TABLES)
            missing = expected - files.keys()
            if missing:
                raise ValueError("Missing CSV files: " + ", ".join(sorted(missing)))
        counts = import_data(command, args.schema, files, args.replay_reader)
    except (OSError, ValueError, csv.Error, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 1
    print(f"Imported into schema {args.schema}: "
          + ", ".join(f"{table}={count:,}" for table, count in counts.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
