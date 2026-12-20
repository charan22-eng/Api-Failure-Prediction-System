import unittest

from delay import detection_delays


def sample(target, step, incident, alert):
    return dict(seed=1, target=target, step=step, scenario="slow",
                incident=incident, alert=alert)


class DelayTests(unittest.TestCase):
    def test_interleaved_targets_misses_and_repeated_alarms(self):
        rows = [sample("a", 1, True, False), sample("b", 1, True, True),
                sample("a", 2, True, True), sample("b", 2, True, True),
                sample("a", 3, False, True), sample("a", 4, True, False)]
        self.assertEqual(detection_delays(rows, "alert")["slow"],
                         dict(episodes=3, missed=1, median_steps=.5, max_steps=1))

    def test_missing_steps_separate_episodes(self):
        rows = [sample("a", 1, True, False), sample("a", 3, True, False)]
        self.assertEqual(detection_delays(rows, "alert")["slow"],
                         dict(episodes=2, missed=2, median_steps=None, max_steps=None))
        with self.assertRaises(ValueError):
            detection_delays(reversed(rows), "alert")
