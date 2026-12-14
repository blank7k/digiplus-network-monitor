DGP1.eyJ2IjoxLCJyIjoiMjMzMDYxIiwibiI6IlJvaGl0IFByYXNhZCIsInMiOjE3OTcyMjc0MzY4OTcsImEiOnsiYTEiOiIyNzMzNzkiLCJhMiI6IjY4MDAyLjA5IiwiYTMiOiIyNCIsImE0IjoiNDIuMDUiLCJhNSI6Ik1IMTEzMS0yLE1IMTEzMS0zLE1IMTgzMS0yLE1IMjk1NC0xLE1INTg2Mi0xLE1INjQ1MC0yIiwiYTYiOiI2ODAxMC4xOCIsImE3IjoiMjIifSwidCI6eyJhMSI6WzE0NzE3MTAsMTQ3NTQ2N10sImEyIjpbMTQ4MTA1MiwxNDg2NTA0XSwiYTMiOlsxNDk0ODgxLDE0OTYwNTBdLCJhNCI6WzE1MDUyMjksMTUwNjk0NV0sImE1IjpbMjEwMDQ3OSwyMTAwNDc5XSwiYTYiOls0NzMwNzYyLDQ3MzA3NjJdLCJhNyI6WzQ3MzE5NDgsNDczMTk0OF19LCJjciI6NDU0MzYwMywiZyI6NDczNTA1MH0.qiu0sh

video link - https://drive.google.com/file/d/1BmIH3xx_bae9YOgjclbxs7OYtNX6hn-x/view?usp=sharing

# Night shift handover

Before the change request, the network carried **68,002.09 GB** over 7–8 December 2026 UTC. Across 480 cells, the pipeline found **24 unplanned site incidents**, **6 planned incidents** and **6 suspected sleeping cells**. The dashboard shows when each event occurred and the traffic evidence behind each suspect.

## Run locally

Use Python 3.9 or newer. Both scripts use only the Python standard library. Run these commands in PowerShell.

```powershell
git clone https://github.com/blank7k/digiplus-network-monitor.git
cd digiplus-network-monitor
New-Item -ItemType Directory -Force data
```

Copy the three original assessment files into `data/` as `kpi_5min.csv`, `cells.csv` and `maintenance.csv`. The CSVs and generated SQLite database stay out of Git. Run both commands from the repository root.

```powershell
python pipeline.py 4
python main.py
```

The first command rebuilds `data/network.db` and prints the results. The second serves the dashboard at [127.0.0.1:8000](http://127.0.0.1:8000). Stop it with Ctrl+C before rebuilding. Restart it after a change because the server takes a snapshot at startup.

- Search for `MH1131` to compare the site's three cells. Hover over the timeline to see the UTC timestamp and state of a five-minute slot.
- Filter site incidents by **Unplanned** to review the 24 events requiring investigation.
- Open [the JSON report](http://127.0.0.1:8000/api/report) to inspect the timelines, incidents and suspects. Its top-level `handover_ref` is `NOC-3880`.

## Change request

After running the baseline once, stop the dashboard and put `kpi_late.csv` in `data/`. Run these commands from the project root.

```powershell
python pipeline.py --late
python main.py
```

The update reads only the late CSV and uses the existing SQLite database. It inserts missing keys and replaces a reading only when the incoming sequence is higher. Of 91 rows, 66 filled gaps and 25 replaced readings. Repeating the update skipped all 91. The database now holds 273,445 readings.

The same transaction saves a three-slot minimum for outages. The pipeline rescans the sorted SQLite records to recalculate counter differences and site incidents. The dashboard picks up the rule at startup. Running `python pipeline.py 4` rebuilds the baseline and resets the minimum to two slots.

| Revised metric | Result |
|---|---:|
| A6 · Total traffic | 68,010.18 GB |
| A7 · Unplanned incidents | 22 |
| Planned incidents | 6 |

## Baseline results

| Metric | Result |
|---|---:|
| Input rows | 278,842 |
| Duplicate rows removed | 5,463 |
| A1 · Clean readings | 273,379 |
| A2 · Downlink traffic | 68,002.09 GB |
| A3 · Unplanned incidents | 24 |
| A4 · Mean PRB utilisation | 42.05% |
| A5 · Sleeping-cell suspects | 6 |

### Sleeping-cell evidence

A suspect needs at least six consecutive five-minute slots on day 2 with full availability (300 seconds), zero traffic and positive traffic in the matching slots on day 1. Each comparison requires consecutive readings to calculate traffic. A gap breaks the streak. Comparing the same time on both days helps exclude cells that are routinely quiet.

The table shows each cell's longest qualifying stretch on 8 December. Day 1 refers to the same time window on 7 December. End times are exclusive.

| Cell | UTC window | Minutes | Day 1 GB | Day 2 GB |
|---|---|---:|---:|---:|
| MH1131-2 | 05:40–08:40 | 180 | 14.897 | 0 |
| MH1131-3 | 08:35–11:00 | 145 | 10.614 | 0 |
| MH1831-2 | 11:35–14:30 | 175 | 7.211 | 0 |
| MH2954-1 | 08:00–11:35 | 215 | 6.137 | 0 |
| MH5862-1 | 08:40–11:30 | 170 | 4.300 | 0 |
| MH6450-2 | 10:00–13:35 | 215 | 42.313 | 0 |

## Data dictionary correction

The dictionary assigns the 0–1 ratio to BRAVO. Among BRAVO's 81,644 non-empty clean readings, 81,480 exceed 1. All 69,411 non-empty CHARLIE readings are at or below 0.995. The raw ranges and averages indicate that **CHARLIE sends ratios**.

| Vendor | Raw mean | Raw maximum | Conversion to percent |
|---|---:|---:|---|
| ALPHA | 42.10984 | 99.5 | Keep as reported |
| BRAVO | 41.98931 | 99.5 | Keep as reported |
| CHARLIE | 0.42023 | 0.995 | Multiply by 100 |

The pipeline skips 1,430 empty values and averages all 271,949 converted observations. Each observation has equal weight.

## How the baseline pipeline works

```mermaid
flowchart TD
    A[CSV reader] --> B[Worker processes]
    B --> C[Single SQLite writer]
    C --> D[Clean readings ordered by cell and time]
    D --> E[Traffic and PRB]
    D --> F[Incident detection]
    D --> G[Sleeping cell detection]
    H[Maintenance windows] --> F
    I[Cell metadata] --> D
    F --> J[Dashboard and JSON report]
    G --> J
    D --> J
    E --> K[Terminal results]
```

1. **Read and deduplicate.** `pipeline.py` streams rows in batches of 2,000. At most two batches per worker are pending. Workers parse fields and the parent writes to SQLite. A primary key on `(cell, ts)` keeps one row per slot. A later conflict replaces the stored row only if its `ingest_seq` is higher.
2. **Handle late arrivals.** Processing waits until ingestion finishes, then scans the database in cell and timestamp order. This handles the two-hour lateness allowance without keeping the complete CSV in memory.
3. **Calculate traffic.** The first reading per cell contributes zero. Subsequent readings contribute the counter difference. If the counter falls, the current reading is the volume after restart. One GB is 1,000,000,000 bytes.
4. **Detect incidents.** Two or more consecutive slots with `avail_sec == 0` form a cell outage. Missing slots break the run. Overlapping outages at the same site merge. Events that only touch at their boundaries stay separate.
5. **Classify maintenance.** Subtract 5 hours 30 minutes from IST to obtain UTC. An entire merged incident must fit within one approved window at the same site to count as planned. Partial overlap counts as unplanned.

## Benchmark

Run each command separately from the repository root with the dashboard stopped.

```powershell
python pipeline.py 1
python pipeline.py 4
```

| Worker processes | Input rows per second on my Windows machine |
|---:|---:|
| 1 | 50,283 |
| 4 | 38,841 |

Each figure comes from one run over the same 278,842 input rows. The timer includes worker startup, reading, parsing, SQLite writes and commit. It excludes analysis and dashboard rendering. Both runs returned identical answers. Four workers were slower on this machine. Process startup, batch transfers and the single writer may explain the difference. I did not measure those costs separately.

## Scope and limitations

- Ingestion streams from a finite CSV. The console shows a snapshot and does not update as rows arrive.
- The timeline covers the supplied 48 hours. Missing slots and retired cells have separate states.
- The sleeping-cell rule uses one previous day as a baseline. An unusual change in demand could also explain a suspect, so the evidence needs operator review.
- I kept the interface local and omitted automatic refresh and historical trend storage.

