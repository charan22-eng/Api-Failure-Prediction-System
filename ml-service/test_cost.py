import unittest
from cost import Rolling, timings


class CostTests(unittest.TestCase):
    def test_nearest_rank_and_total(self):
        values = timings(list(range(1000, 101000, 1000)))
        self.assertEqual(values["p95_us"], 95)
        self.assertEqual(values["p100_us"], 100)
        self.assertEqual(values["total_ms"], 5.05)

    def test_separate_targets_and_scale_floor(self):
        rule = Rolling()
        for _ in range(50):
            rule.observe("a", 200, 10)
        self.assertEqual(rule.observe("a", 200, 13)[0], 1)
        self.assertEqual(rule.observe("a", 200, 14)[0], -1)
        self.assertEqual(rule.observe("b", 200, 14)[0], 1)
