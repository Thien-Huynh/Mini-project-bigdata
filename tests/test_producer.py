"""Test producer: trạng thái gửi đi là trạng thái món. Chạy trong container producer: make test"""

import sys
import unittest

sys.path.insert(0, "/app")

import pandas as pd

import threading

import replay
from replay import build_order_items, order_record, send_paced

ORDERS = pd.DataFrame({
    "order_id":    [10, 11],
    "status":      ["Cancelled", "Unknown"],
    "num_of_item": [2, 1],
})
ITEMS = pd.DataFrame({
    "id":          [1, 2, 3],
    "order_id":    [10, 10, 11],
    "user_id":     [7, 7, 8],
    "product_id":  [3, 4, 5],
    "status":      ["Complete", "Cancelled", "Shipped"],
    "created_at":  pd.to_datetime(["2023-01-01", "2023-01-01", "2023-01-02"]),
    "returned_at": pd.to_datetime([None, None, None]),
    "sale_price":  [50.0, 20.0, 30.0],
})


class OrderItemsTest(unittest.TestCase):
    def records(self):
        return {r["order_item_id"]: r for r in
                (order_record(row) for row in build_order_items(ORDERS, ITEMS).itertuples(index=False))}

    def test_item_status_kept_when_order_cancelled(self):
        r = self.records()[1]
        self.assertEqual((r["status"], r["order_status"]), ("Complete", "Cancelled"))

    def test_item_kept_when_order_status_unknown(self):
        # Trước đây bản tin mang trạng thái đơn "Unknown" và stream lọc mất dòng này
        self.assertEqual(self.records()[3]["status"], "Shipped")

    def test_every_sent_status_passes_stream_whitelist(self):
        whitelist = {"Processing", "Shipped", "Complete", "Returned", "Cancelled"}
        self.assertTrue(all(r["status"] in whitelist for r in self.records().values()))



class FakeProducer:
    def __init__(self):
        self.sent = 0

    def produce(self, topic, key, value, on_delivery=None):
        self.sent += 1

    def poll(self, timeout):
        pass

    def flush(self):
        pass


class SendPacedTest(unittest.TestCase):
    def setUp(self):
        self.fake = FakeProducer()
        self.orig = replay.make_producer
        replay.make_producer = lambda: self.fake

    def tearDown(self):
        replay.make_producer = self.orig

    @staticmethod
    def records():
        return ({"user_id": i, "session_id": None} for i in range(50))

    def test_loop_keeps_sending_for_whole_window(self):
        # File chỉ 50 dòng nhưng phát lặp ở 1000 r/s trong 0,5 giây → ~500 bản ghi
        stats = send_paced("t", "topic", self.records, 1000, threading.Event(), duration=0.5, loop=True)
        self.assertEqual(stats["sent"], self.fake.sent)
        self.assertGreater(stats["sent"], 300)
        self.assertLessEqual(stats["sent"], 520)
        self.assertAlmostEqual(stats["rate"], stats["sent"] / stats["seconds"], delta=1)

    def test_rate_counts_whole_window_when_file_runs_out(self):
        # Không lặp: 50 bản ghi hết ngay, tốc độ thật tính trên cả cửa sổ 0,5 giây
        stats = send_paced("t", "topic", self.records, 1000, threading.Event(), duration=0.5)
        self.assertEqual(stats["sent"], 50)
        self.assertEqual(stats["seconds"], 0.5)
        self.assertEqual(stats["rate"], 100)


if __name__ == "__main__":
    unittest.main(verbosity=2)
