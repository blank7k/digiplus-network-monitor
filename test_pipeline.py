"""Baseline assessment rules. Run python -m unittest -v test_pipeline."""
import csv
import io
import sqlite3
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pipeline

GB = 1_000_000_000
START = datetime(2026, 12, 7)


def at(slot):
    return START + timedelta(minutes=5 * slot)


def row(slot, total=0, cell="X-1", avail=300, prb="", seq=None):
    return (slot + 1 if seq is None else seq, at(slot).isoformat() + "Z",
            cell, total, prb, 0, 0, 0, avail)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        data = patch.object(pipeline, "DATA", Path(folder.name))
        data.start()
        self.addCleanup(data.stop)
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.write("cells.csv", "cell_id,site_id,vendor,decommissioned_at", [
            ("X-1", "X", "ALPHA", ""),
            ("X-2", "X", "BRAVO", ""),
            ("Y-1", "Y", "CHARLIE", ""),
        ])
        self.maintenance([])

    def write(self, name, header, rows):
        with (pipeline.DATA / name).open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header.split(","))
            writer.writerows(rows)

    def maintenance(self, rows):
        self.write("maintenance.csv", "site_id,start_ist,end_ist", rows)

    def load(self, rows, workers=1):
        self.write("kpi_5min.csv",
                   "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,"
                   "drop_calls,call_attempts,avail_sec", rows)
        return pipeline.ingest(self.db, workers)

    def analyze(self, rows):
        self.load(rows)
        output = io.StringIO()
        with redirect_stdout(output):
            events, suspects = pipeline.analyze(self.db)
        self.output = output.getvalue().splitlines()
        return events, suspects

    def test_highest_sequence_wins_even_if_last_row_is_stale(self):
        self.assertEqual(self.load([row(0, 10, seq=1), row(0, 20, seq=3),
                                    row(0, 30, seq=2)]), 3)
        self.assertEqual(self.db.execute("SELECT seq,total FROM readings").fetchall(),
                         [(3, 20)])

    def test_one_and_four_workers_agree_across_batch_boundary(self):
        # The replacement for slot 0 arrives in the second batch.
        rows = [row(0, i, seq=i) for i in range(2001)]
        rows.append(row(0, 99, cell="X-2", seq=2001))
        for workers in (1, 4):
            with self.subTest(workers=workers):
                self.assertEqual(self.load(rows, workers), 2002)
                result = self.db.execute("SELECT cell,total FROM readings ORDER BY cell")
                self.assertEqual(result.fetchall(), [("X-1", 2000), ("X-2", 99)])

    def test_late_reading_is_sorted_before_counter_delta(self):
        self.analyze([row(0, GB, seq=1), row(2, 4*GB, seq=2), row(1, 2*GB, seq=3)])
        self.assertIn("A2 total GB: 3.00", self.output)

    def test_first_reading_per_cell_and_counter_reset(self):
        # X contributes 0 + 3 + 2 GB. Y has only its initial reading.
        self.analyze([row(0, 10*GB), row(1, 13*GB), row(2, 2*GB),
                      row(0, 50*GB, cell="Y-1")])
        self.assertIn("A2 total GB: 5.00", self.output)

    def test_gap_and_partial_availability_break_down_runs(self):
        events, _ = self.analyze([row(0, avail=0), row(2, avail=0),
                                  row(3, avail=1), row(4, avail=0)])
        self.assertEqual(events, [])

    def test_two_down_slots_at_end_count_as_one_incident(self):
        events, _ = self.analyze([row(0, avail=0), row(1, avail=0)])
        self.assertEqual(events, [("X", at(0), at(2), ["X-1"], False)])

    def test_overlaps_merge_only_within_same_site(self):
        rows = [row(i, cell=c, avail=0) for c, start in
                [("X-1", 0), ("X-2", 1), ("Y-1", 0)] for i in (start, start+1)]
        events, _ = self.analyze(rows)
        self.assertEqual(events, [
            ("X", at(0), at(3), ["X-1", "X-2"], False),
            ("Y", at(0), at(2), ["Y-1"], False)])
        self.assertIn("A3 unplanned incidents: 2", self.output)

    def test_touching_intervals_do_not_overlap(self):
        events, _ = self.analyze([row(i, cell="X-1" if i < 2 else "X-2", avail=0)
                                  for i in range(4)])
        self.assertEqual(len(events), 2)

    def test_ist_window_across_utc_date_boundary(self):
        # 05:20 to 05:30 IST corresponds to 23:50 to midnight UTC.
        self.maintenance([("X", "2026-12-08 05:20", "2026-12-08 05:30")])
        events, _ = self.analyze([row(286, avail=0), row(287, avail=0)])
        self.assertEqual(events, [("X", at(286), at(288), ["X-1"], True)])
        self.assertIn("A3 unplanned incidents: 0", self.output)

    def test_partial_maintenance_is_unplanned_after_merge(self):
        self.maintenance([("X", "2026-12-07 05:30", "2026-12-07 05:40")])
        events, _ = self.analyze([row(0, avail=0), row(1, avail=0),
                                  row(1, cell="X-2", avail=0), row(2, cell="X-2", avail=0)])
        self.assertEqual(events, [("X", at(0), at(3), ["X-1", "X-2"], False)])

    def test_prb_converts_charlie_ignores_blanks_and_keeps_zero(self):
        self.analyze([row(0, prb=10), row(1, prb=""), row(2, prb=0),
                      row(0, cell="X-2", prb=20), row(0, cell="Y-1", prb=0.5)])
        # (10 + 0 + 20 + 50) / 4
        self.assertIn("A4 mean PRB assuming CHARLIE ratios: 20.00%", self.output)

    def test_sleep_requires_six_slots_and_busy_baseline(self):
        rows = []
        for cell in ("X-1", "X-2", "Y-1"):
            for i in range(7):
                rows.append(row(i, 0 if cell == "X-2" else i*GB, cell))
                # Y has only five quiet slots. X-2 is quiet on both days.
                total = 7*GB if cell == "Y-1" and i == 6 else 6*GB
                rows.append(row(288+i, total, cell))
        _, suspects = self.analyze(rows)
        self.assertEqual(suspects, [("X-1", at(289), at(295), 6*GB)])


if __name__ == "__main__":
    unittest.main()
