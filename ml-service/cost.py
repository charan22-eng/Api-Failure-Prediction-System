"""Compare single-process detector call costs on identical precomputed streams."""
import json
import platform
from collections import defaultdict, deque
from math import ceil
from statistics import median
from time import perf_counter_ns

import sklearn
from evaluate import SEEDS, stream, metrics
from latency import LatencyMonitor


class ForestFirst(LatencyMonitor):
    """Reference order used before the early return in LatencyMonitor."""
    def _predict(self, model, history, latency):
        score = int(model.predict([[latency]])[0])
        if score == -1 and not self._slow(history, latency):
            return 1
        return score


class Rolling:
    """Reference-only MAD implementation for successful readings on fixed targets."""
    def __init__(self):
        self.history = defaultdict(lambda: deque(maxlen=1000))

    def observe(self, name, status, value):
        history = self.history[name]
        alert = False
        if len(history) >= 50:
            center = median(history)
            mad = median(abs(x - center) for x in history)
            alert = value > center + 3 * max(1, 1.4826 * mad)
        history.append(value)
        return (-1 if alert else 1), None


def timings(samples):
    ordered = sorted(samples)
    return dict(calls=len(samples), total_ms=round(sum(samples) / 1e6, 3),
                **{f"p{q}_us": round(ordered[ceil(len(samples) * q / 100) - 1] / 1000, 3)
                   for q in (50, 95, 99, 100)})


def measure():
    names = ("production", "forest_first", "rolling_mad")
    durations = {name: [] for name in names}
    rows = []
    for index, seed in enumerate(SEEDS):
        data = list(stream(seed))
        monitors = {"production": LatencyMonitor(), "forest_first": ForestFirst(), "rolling_mad": Rolling()}
        for step, _, factor, target, value in data:
            row = dict(incident=factor > 1)
            offset = (index + step) % len(names)
            for name in names[offset:] + names[:offset]:
                observe = monitors[name].observe
                start = perf_counter_ns()
                prediction, _ = observe(target, 200, value)
                elapsed = perf_counter_ns() - start
                if step >= 0:
                    durations[name].append(elapsed)
                    row[name] = prediction == -1
            if step >= 0:
                rows.append(row)
    changed = sum(r["production"] != r["forest_first"] for r in rows)
    if changed:
        raise RuntimeError(f"Changed {changed} forest decisions")
    return dict(forest_decision_changes=changed, python=platform.python_version(), sklearn=sklearn.__version__,
                architecture=platform.machine(), seeds=list(SEEDS),
                disagreements=sum(r["production"] != r["rolling_mad"] for r in rows),
                detectors={k: dict(timing=timings(durations[k]), metrics=metrics(rows, k))
                           for k in names})


if __name__ == "__main__":
    print(json.dumps(measure(), indent=2))
