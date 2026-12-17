"""Deterministic synthetic latency check. No real services are contacted."""
import json
from random import Random

from latency import LatencyMonitor


def benchmark(seed, multiplier, slow_only):
    rng = Random(seed)
    monitor = LatencyMonitor(slow_only=slow_only)
    baselines = {"catalog": 50, "orders": 350}
    counts = {"tp": 0, "fp": 0, "tn": 0, "fn": 0}
    for i in range(300):
        for name, center in baselines.items():
            spike = i >= 100 and (i - 100) % 20 == 0
            latency = max(1, round(rng.gauss(center, center * 0.1)))
            if spike:
                latency = round(latency * multiplier)
            prediction, _ = monitor.observe(name, 200, latency)
            if i >= 100:
                counts[("t" if spike == (prediction == -1) else "f")
                       + ("p" if prediction == -1 else "n")] += 1
    tp, fp, tn, fn = counts.values()
    return {**counts, "precision": tp / max(1, tp + fp), "recall": tp / (tp + fn),
            "false_positive_rate": fp / (fp + tn)}


if __name__ == "__main__":
    for seed, multiplier in [(42, 4), (101, 1.25)]:
        for slow_only in [False, True]:
            metrics = benchmark(seed, multiplier, slow_only)
            print(json.dumps(dict(seed=seed, multiplier=multiplier, slow_only=slow_only, **metrics)))
