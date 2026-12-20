import unittest
from unittest.mock import patch

from latency import LatencyMonitor


class LatencyTests(unittest.TestCase):
    def test_errors_do_not_train_baselines(self):
        monitor = LatencyMonitor()
        for status, reason in [(-1, "timeout"), (0, "transport"), (429, "http"), (503, "http")]:
            self.assertEqual(monitor.observe("demo", status, 10), (-1, reason))
        self.assertEqual(monitor.summary()["data_points"], 0)

    def test_warmup_and_eviction_are_per_target(self):
        monitor = LatencyMonitor(capacity=2)
        for i in range(50):
            monitor.observe("fast", 200, 20 + i % 10)
        self.assertEqual(monitor.summary()["trained_targets"], 1)
        self.assertEqual(monitor.observe("slow", 200, 900), (1, "warmup"))
        monitor.observe("third", 200, 3)
        self.assertEqual(monitor.summary()["trained_targets"], 0)
        self.assertEqual(monitor.summary()["tracked_targets"], 2)

    @patch("latency.IsolationForest")
    def test_retraining_does_not_repeat_at_window_capacity(self, forest):
        forest.return_value.fit.return_value.predict.return_value = [1]
        monitor = LatencyMonitor()
        for i in range(1005):
            monitor.observe("a", 200, i)
        self.assertEqual(forest.call_count, 11)
        self.assertEqual(monitor.summary()["data_points"], 1000)
        forest.return_value.fit.return_value.predict.return_value = [-1]
        self.assertEqual(monitor.observe("a", 200, 3000), (-1, "latency"))

    @patch("latency.IsolationForest")
    def test_unusually_fast_samples_are_not_slowdown_alerts(self, forest):
        forest.return_value.fit.return_value.predict.return_value = [-1]
        monitor = LatencyMonitor()
        for _ in range(50):
            monitor.observe("api", 200, 100)
        self.assertEqual(monitor.observe("api", 200, 20), (1, "normal"))
        self.assertEqual(monitor.observe("api", 200, 101), (1, "normal"))
        self.assertEqual(monitor.observe("api", 200, 400), (-1, "latency"))

    @patch("latency.IsolationForest")
    def test_prediction_gate_preserves_training_and_forest_veto(self, forest):
        model = forest.return_value.fit.return_value
        model.predict.return_value = [1]
        monitor = LatencyMonitor()
        for _ in range(100):
            monitor.observe("catalog", 200, 10)
        self.assertEqual(forest.call_count, 2)
        model.predict.assert_not_called()
        self.assertEqual(monitor.observe("catalog", 200, 13), (1, "normal"))
        model.predict.assert_not_called()
        self.assertEqual(monitor.observe("catalog", 200, 99), (1, "normal"))
        model.predict.assert_called_once_with([[99]])
        self.assertEqual(monitor.summary()["data_points"], 102)

    @patch("latency.IsolationForest")
    def test_raw_detector_still_considers_fast_outliers(self, forest):
        forest.return_value.fit.return_value.predict.return_value = [-1]
        monitor = LatencyMonitor(slow_only=False)
        for _ in range(50):
            monitor.observe("orders", 200, 350)
        self.assertEqual(monitor.observe("orders", 200, 15), (-1, "latency"))
