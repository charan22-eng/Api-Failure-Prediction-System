import json
import unittest
from pathlib import Path

from evaluate import evaluate, metrics


class EvaluationTests(unittest.TestCase):
    def test_empty_denominators_are_undefined(self):
        result = metrics([{"incident": False, "alarm": False}], "alarm")
        self.assertIsNone(result["precision"])
        self.assertIsNone(result["recall"])
        self.assertEqual(result["false_positive_rate"], 0)

    def test_replay_matches_published_results(self):
        report = evaluate()
        self.assertEqual(report["scored"], 1200)
        self.assertEqual(report["status_checks"], {
            "-1": "timeout", "0": "transport", "429": "http", "503": "http"})
        for detector in ("production", "rolling_mad", "forest"):
            result = report[detector]
            for key in ("tp", "tn", "fp", "fn"):
                self.assertEqual(result["overall"][key],
                                 sum(t[key] for t in result["by_target"].values()))
        self.assertEqual(report["production"]["scenarios"]["spike"]["alerts"], 36)
        self.assertEqual(report["production"]["scenarios"]["fast"]["alerts"], 0)
        expected = json.loads(Path(__file__).with_name("evaluation.json").read_text())
        self.assertEqual(report, expected, "Review changes before refreshing evaluation.json")
