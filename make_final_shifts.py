#!/usr/bin/env python3
"""Cut final-format test shifts (10-15 minute fragments) from the Buddee CSV data.

Each fragment contains only what the driver saw at the time: feed snapshots,
notifications without reaction_ts/status, and orders without
status/final_price/cancel_ts.
"""

import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path
import random
import sys

DAY = "2025-12-21"
FMT = "%Y-%m-%d %H:%M:%S"
NOTIFICATION_HIDDEN = {"reaction_ts", "status"}
ORDER_HIDDEN = {"status", "final_price", "cancel_ts"}
MIN_NOTIFICATIONS = 2
MIN_NONEMPTY_SNAPSHOTS = 10


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = next(reader)
        yield header
        yield from reader


def parse(value):
    return datetime.strptime(value, FMT)


def pick_windows(data_dir, count, seed):
    """Choose shifts from different hours and a window with notifications."""
    shifts = {}
    source = rows(data_dir / "shifts.csv")
    header = next(source)
    col = {name: i for i, name in enumerate(header)}
    for row in source:
        if not row[col["shift_start"]].startswith(DAY):
            continue
        start, end = parse(row[col["shift_start"]]), parse(row[col["shift_end"]])
        if end - start >= timedelta(minutes=15):
            shifts[row[col["shift_id"]], row[col["driver_id"]]] = (start, end)

    notifications = {}
    source = rows(data_dir / "smart_notifications.csv")
    header = next(source)
    col = {name: i for i, name in enumerate(header)}
    for row in source:
        key = row[col["shift_id"]], row[col["driver_id"]]
        if key in shifts:
            notifications.setdefault(key, []).append(parse(row[col["sent_ts"]]))

    rng = random.Random(20251221)
    keys = sorted(key for key in shifts if len(notifications.get(key, ())) >= 5)
    rng.shuffle(keys)
    chosen, hours = [], []
    for key in keys:
        start, end = shifts[key]
        if sum(1 for hour in hours if hour == start.hour) >= 3:
            continue
        minutes = rng.randint(10, 15)
        length = timedelta(minutes=minutes)
        latest = int((end - start - length).total_seconds() // 60)
        starts = [start + timedelta(minutes=m) for m in range(latest + 1)]
        starts = [s for s in starts if sum(
            s <= t <= s + length for t in notifications[key]) >= MIN_NOTIFICATIONS]
        if not starts:
            continue
        window_start = rng.choice(starts)
        chosen.append((key, window_start, window_start + length))
        hours.append(start.hour)
        if len(chosen) == count:
            break
    return sorted(chosen, key=lambda item: item[1])


def main():
    project = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=project / "data")
    parser.add_argument("--out", type=Path, default=project / "data" / "final_shifts")
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args()

    # Over-select candidates: some have too few snapshots and are dropped below.
    windows = pick_windows(args.data_dir, args.count * 5, 20251221)
    by_key = {key: (i, lo, hi) for i, (key, lo, hi) in enumerate(windows)}
    feed = [[] for _ in windows]
    order_ids = [set() for _ in windows]

    source = rows(args.data_dir / "feed_snapshots.csv")
    feed_header = next(source)
    col = {name: i for i, name in enumerate(feed_header)}
    for row in source:
        ts = row[col["ts"]]
        if not ts.startswith(DAY):
            continue
        item = by_key.get((row[col["shift_id"]], row[col["driver_id"]]))
        if item and item[1] <= parse(ts) <= item[2]:
            feed[item[0]].append(row)
            order_ids[item[0]].update(filter(None, row[col["order_ids"]].split(";")))

    notes = [[] for _ in windows]
    source = rows(args.data_dir / "smart_notifications.csv")
    note_header = next(source)
    col = {name: i for i, name in enumerate(note_header)}
    keep = [i for i, name in enumerate(note_header) if name not in NOTIFICATION_HIDDEN]
    for row in source:
        item = by_key.get((row[col["shift_id"]], row[col["driver_id"]]))
        if item and item[1] <= parse(row[col["sent_ts"]]) <= item[2]:
            notes[item[0]].append([row[i] for i in keep])
            order_ids[item[0]].add(row[col["order_id"]])
    note_header = [note_header[i] for i in keep]

    # Keep one shift per hour, preferring those with enough non-empty snapshots.
    chosen, hours = [], set()
    candidates = list(range(len(windows)))
    random.Random(20251221).shuffle(candidates)
    for i in candidates:
        lo = windows[i][1]
        nonempty = sum(1 for row in feed[i] if row[feed_header.index("order_ids")])
        stamps = [parse(row[feed_header.index("ts")]) for row in feed[i]]
        stamps += [parse(row[3]) for row in notes[i]]
        # The data span, not just the window, must last 10-15 minutes.
        if (nonempty >= MIN_NONEMPTY_SNAPSHOTS and lo.hour not in hours
                and stamps and max(stamps) - min(stamps) >= timedelta(minutes=10)):
            chosen.append(i)
            hours.add(lo.hour)
        if len(chosen) == args.count:
            break
    chosen.sort(key=lambda i: windows[i][1])
    if len(chosen) < args.count:
        print(f"Only {len(chosen)} suitable shifts found", file=sys.stderr)
        return 1
    windows = [windows[i] for i in chosen]
    feed = [feed[i] for i in chosen]
    notes = [notes[i] for i in chosen]
    order_ids = [order_ids[i] for i in chosen]


    source = rows(args.data_dir / "orders.csv")
    order_header = next(source)
    col = {name: i for i, name in enumerate(order_header)}
    keep = [i for i, name in enumerate(order_header) if name not in ORDER_HIDDEN]
    orders = [[] for _ in windows]
    for row in source:
        for i, (key, lo, hi) in enumerate(windows):
            if row[col["order_id"]] in order_ids[i] and parse(row[col["created_ts"]]) <= hi:
                orders[i].append([row[j] for j in keep])
    order_header = [order_header[i] for i in keep]

    args.out.mkdir(parents=True, exist_ok=True)
    index = [["shift", "shift_id", "driver_id", "window_start", "window_end",
              "snapshots", "nonempty_snapshots", "notifications", "orders"]]
    for i, ((shift_id, driver_id), lo, hi) in enumerate(windows, start=1):
        folder = args.out / f"shift_{i:02d}"
        folder.mkdir(exist_ok=True)
        for name, header, body in (
            ("feed_snapshots.csv", feed_header, feed[i - 1]),
            ("smart_notifications.csv", note_header, notes[i - 1]),
            ("orders.csv", order_header, orders[i - 1]),
        ):
            with (folder / name).open("w", encoding="utf-8", newline="") as target:
                writer = csv.writer(target, lineterminator="\n")
                writer.writerow(header)
                writer.writerows(body)
        nonempty = sum(1 for row in feed[i - 1] if row[feed_header.index("order_ids")])
        index.append([f"shift_{i:02d}", shift_id, driver_id, lo.strftime(FMT),
                      hi.strftime(FMT), len(feed[i - 1]), nonempty,
                      len(notes[i - 1]), len(orders[i - 1])])
        print(index[-1])
    with (args.out / "index.csv").open("w", encoding="utf-8", newline="") as target:
        csv.writer(target, lineterminator="\n").writerows(index)
    return 0


if __name__ == "__main__":
    sys.exit(main())
