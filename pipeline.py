"""Run from the project folder with py pipeline.py 4. Python 3.9+."""
import csv
import sqlite3
import sys
from collections import defaultdict, deque
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta
from itertools import islice, groupby
from pathlib import Path
from time import perf_counter

DATA = Path("data")
STEP = timedelta(minutes=5)
DAY = timedelta(days=1)
DAY2 = datetime(2026, 12, 8)
RATIO_VENDOR = "CHARLIE"  # verify using the printed raw ranges
MIN_DOWN = 2

def read_csv(name):
    with (DATA / name).open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)

def parse(batch):
    for_db = []
    for r in batch:
        p = r["prb_util"].strip()
        for_db.append((r["cell_id"], r["ts"], int(r["ingest_seq"]),
                       int(r["dl_bytes_total"]), float(p) if p else None,
                       int(r["avail_sec"]), int(r["rrc_conn"] or 0)))
    return for_db

def ingest(db, workers):
    db.execute("DROP TABLE IF EXISTS readings")
    db.execute("""CREATE TABLE readings(
        cell TEXT, ts TEXT, seq INTEGER, total INTEGER, prb REAL,
        avail INTEGER, users INTEGER, PRIMARY KEY(cell,ts)) WITHOUT ROWID""")
    sql = """INSERT INTO readings VALUES (?,?,?,?,?,?,?)
             ON CONFLICT(cell,ts) DO UPDATE SET seq=excluded.seq,
             total=excluded.total, prb=excluded.prb, avail=excluded.avail,
             users=excluded.users WHERE excluded.seq > readings.seq"""
    rows = read_csv("kpi_5min.csv")
    count = 0
    pending = deque()
    # Keep a bounded queue. Only the parent writes to SQLite.
    with ProcessPoolExecutor(max_workers=workers) as pool:
        while True:
            batch = list(islice(rows, 2000))
            if not batch:
                break
            count += len(batch)
            pending.append(pool.submit(parse, batch))
            if len(pending) >= 2 * workers:
                db.executemany(sql, pending.popleft().result())
        while pending:
            db.executemany(sql, pending.popleft().result())
    db.commit()
    return count

def utc(s):
    return datetime.fromisoformat(s.rstrip("Z"))

def windows():
    result = defaultdict(list)
    offset = timedelta(hours=5, minutes=30)
    for r in read_csv("maintenance.csv"):
        result[r["site_id"]].append((utc(r["start_ist"]) - offset,
                                     utc(r["end_ist"]) - offset))
    return result

def incidents(runs, approved):
    merged = []
    for site, start, end, cell in sorted(runs):
        # Half-open intervals: touching at a boundary is not overlap.
        if merged and merged[-1][0] == site and start < merged[-1][2]:
            merged[-1][2] = max(merged[-1][2], end)
            merged[-1][3].add(cell)
        else:
            merged.append([site, start, end, {cell}])
    for site, start, end, cells in merged:
        planned = any(a <= start and end <= b for a,b in approved[site])
        yield site, start, end, sorted(cells), planned

def analyze(db):
    meta = {r["cell_id"]:r for r in read_csv("cells.csv")}
    stats = defaultdict(lambda: [0, 0.0, 0.0, 0])
    traffic = 0
    runs, suspects = [], []
    ordered = db.execute("SELECT * FROM readings ORDER BY cell,ts")
    for cell, rows in groupby(ordered, key=lambda row: row[0]):
        info = meta[cell]
        vendor = info["vendor"]
        retired = info["decommissioned_at"]
        previous = last = down = None
        baseline = {}
        streak = best = 0
        evidence = 0
        for _, stamp, seq, total, prb, avail, users in rows:
            t = utc(stamp)
            contiguous = last is not None and t == last + STEP
            volume = 0 if previous is None else (total if total < previous else total-previous)
            traffic += volume
            if prb is not None:
                s = stats[vendor]
                s[0] += 1
                s[1] += prb
                s[2] = max(s[2], prb)
                s[3] += int(prb > 1)
            if down is not None and (avail != 0 or not contiguous):
                if last + STEP - down >= MIN_DOWN * STEP:
                    runs.append((info["site_id"], down, last + STEP, cell))
                down = None
            if avail == 0 and down is None:
                down = t
            if t < DAY2 and contiguous and avail == 300:
                baseline[t] = volume
            yesterday = baseline.get(t-DAY, 0)
            if (t >= DAY2 and contiguous and avail == 300 and volume == 0
                    and yesterday > 0 and (not retired or t < utc(retired))):
                streak += 1
                evidence += yesterday
                if streak > best:
                    best = streak
                    candidate = (cell, t-(streak-1)*STEP, t+STEP, evidence)
            else:
                streak = evidence = 0
            last, previous = t, total
        if down is not None and last + STEP - down >= MIN_DOWN * STEP:
            runs.append((info["site_id"], down, last+STEP, cell))
        if best >= 6:
            suspects.append(candidate)
    events = list(incidents(runs, windows()))
    print(f"A2 total GB: {traffic/1e9:.2f}")
    print("A3 unplanned incidents:", sum(not e[-1] for e in events))
    for vendor, (n, total, peak, above) in sorted(stats.items()):
        print(f"{vendor}: raw mean {total/n:.5f}, max {peak}, above 1: {above}/{n}")
    count = sum(s[0] for s in stats.values())
    pct = sum(s[1]*(100 if v == RATIO_VENDOR else 1) for v,s in stats.items())
    if count:
        print(f"A4 mean PRB assuming {RATIO_VENDOR} ratios: {pct/count:.2f}%")
    print("A5 candidates only: 30+ minutes available with zero traffic, positive yesterday")
    for cell, start, end, amount in suspects:
        print(cell, start, "to", end, "UTC | yesterday MB:", round(amount/1e6,2))
    return events, suspects

def main(workers):
    with sqlite3.connect(DATA / "network.db") as db:
        start = perf_counter()
        raw = ingest(db, workers)
        elapsed = perf_counter() - start
        clean = db.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        print("Raw rows:", raw, "| duplicates removed:", raw-clean)
        print("A1 clean readings:", clean, flush=True)
        print(f"Ingestion including SQLite: {workers} workers, {raw/elapsed:.0f} rows/sec")
        analyze(db)

if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv)>1 else 4)
