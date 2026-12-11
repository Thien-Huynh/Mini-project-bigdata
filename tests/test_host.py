"""Test phần chạy trên host: trần offset của bench, speedup của dashboard. make test"""

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "perf"), str(ROOT / "export")]

import bench
import to_es


class BenchTest(unittest.TestCase):
    def test_offset_cap_above_offered_load(self):
        for rate in bench.STREAM_RATES:
            # mỗi trigger 10 giây phải đọc được ít nhất lượng phát trong 10 giây
            self.assertGreater(bench.max_offsets_for(rate), rate * bench.STREAM_TRIGGER_SEC)

    def test_throughput_counts_kafka_rows_of_both_topics(self):
        progress = [
            {"job": "events", "recorded_at": "2026-01-01T00:00:00.000Z", "input_rows": 10000, "trigger_sec": 5},
            {"job": "events", "recorded_at": "2026-01-01T00:00:10.000Z", "input_rows": 10000, "trigger_sec": 10},
            {"job": "orders", "recorded_at": "2026-01-01T00:00:00.000Z", "input_rows": 5000, "trigger_sec": 10},
            {"job": "raw_events", "recorded_at": "2026-01-01T00:00:00.000Z", "input_rows": 99999, "trigger_sec": 1},
        ]
        self.assertAlmostEqual(bench.kafka_throughput(progress), 1000 + 500)


    def test_old_results_header_gets_new_column(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "results.csv"
            path.write_text("timestamp,group,run_id\n2026-01-01,batch,old\n")
            orig, bench.RESULTS_FILE = bench.RESULTS_FILE, path
            try:
                bench.ensure_results_header()
            finally:
                bench.RESULTS_FILE = orig
            with open(path, newline="") as f:
                reader = csv.DictReader(f)
                rows = list(reader)
            self.assertEqual(reader.fieldnames, bench.RESULT_FIELDS)
            self.assertEqual((rows[0]["run_id"], rows[0]["offered_rps"]), ("old", ""))

    def test_offered_load_is_measured_producer_rate(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "stats.json"
            path.write_text(json.dumps({"total_rps": 13900.5, "topics": {
                "events": {"sent": 600000, "seconds": 60, "rate": 10000},
                "orders": {"sent": 234030, "seconds": 60, "rate": 3900.5}}}))
            self.assertEqual(bench.read_offered(path), 13900.5)
            self.assertEqual(bench.read_offered(Path(d) / "missing.json"), 0.0)


class SpeedupTest(unittest.TestCase):
    @staticmethod
    def doc(run, n, sec, at):
        return ("x", {"job_name": "bench_worker_compare", "run_id": run, "num_workers": n,
                      "duration_sec": sec, "recorded_at": at})

    def test_uses_latest_complete_run_only(self):
        docs = [self.doc("old", 1, 100, "2026-01-01"), self.doc("old", 2, 20, "2026-01-01"),
                self.doc("new", 1, 30, "2026-02-01"), self.doc("new", 2, 20, "2026-02-01")]
        speedup = {d["num_workers"]: d["speedup"] for _, d in to_es.speedup_docs(docs)}
        self.assertEqual(speedup[2], 1.5)

    def test_incomplete_latest_run_ignored(self):
        docs = [self.doc("a", 1, 40, "2026-01-01"), self.doc("a", 2, 20, "2026-01-01"),
                self.doc("b", 2, 10, "2026-03-01")]
        self.assertEqual({d["run_id"] for _, d in to_es.speedup_docs(docs)}, {"a"})


class LatestRunTest(unittest.TestCase):
    def test_only_newest_run_of_each_group_kept(self):
        def doc(job, run, at):
            return ("x", {"job_name": job, "run_id": run, "recorded_at": at})
        docs = [doc("bench_batch", "old", "2026-01-01"), doc("bench_batch", "new", "2026-02-01"),
                doc("bench_stream", "old", "2026-01-01")]      # lần mới chưa đo stream
        kept = {(d["job_name"], d["run_id"]) for _, d in to_es.latest_runs(docs)}
        self.assertEqual(kept, {("bench_batch", "new"), ("bench_stream", "old")})


class ScaleSpeedupTest(unittest.TestCase):
    def test_speedup_per_data_size(self):
        def doc(mb, n, sec):
            return ("x", {"job_name": "bench_size_scale", "run_id": "r", "recorded_at": "2026-01-01",
                          "data_mb": mb, "num_workers": n, "duration_sec": sec})
        docs = [doc(376, 1, 9), doc(376, 2, 10), doc(376, 1, 11), doc(376, 2, 10),
                doc(6008, 1, 45), doc(6008, 2, 30),
                doc(1502, 1, 17)]                      # thiếu số đo 2 worker → bỏ
        out = {d["data_mb"]: d["speedup"] for _, d in to_es.scale_speedup_docs(docs)}
        self.assertEqual(out, {376: 1.0, 6008: 1.5})


class SegmentNameTest(unittest.TestCase):
    def test_six_current_clusters_get_distinct_names(self):
        # Trung bình thật của 6 cụm (08/12/2026): count, frequency, monetary, return_rate, views
        raw = {0: (14644, 2.22, 197.9, 0.058, 12.6), 1: (28513, 0.04, 1.6, 0.0, 1.2),
               2: (3154, 3.03, 410.4, 0.079, 37.7), 3: (7706, 1.32, 14.8, 0.873, 5.1),
               4: (5414, 1.33, 159.2, 0.127, 31.5), 5: (40569, 1.14, 71.8, 0.0, 3.6)}
        stats = [{"cluster_id": k, "count": c, "avg_frequency": f, "avg_monetary": m,
                  "avg_return_rate": r, "avg_views": v} for k, (c, f, m, r, v) in raw.items()]
        self.assertEqual(to_es.name_segments(stats), {
            0: "Mua đều", 1: "Chưa mua / ít hoạt động", 2: "VIP", 3: "Hay trả hàng",
            4: "Xem nhiều, ít đơn", 5: "Phổ thông"})


if __name__ == "__main__":
    unittest.main(verbosity=2)
