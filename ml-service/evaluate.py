"""Paired, chronological replay of labeled synthetic latency observations."""
import json
from collections import Counter, defaultdict
from random import Random
from statistics import median

from latency import LatencyMonitor

SEEDS = (17, 42, 101)
TARGETS = {"catalog": 50, "orders": 350}


def scenario(step):
    if 0 <= step < 60 and step % 10 == 0:
        return "spike", 4
    if 60 <= step < 120 and step % 10 == 0:
        return "mild", 1.25
    if 120 <= step < 140:
        return "sustained", 2
    if 160 <= step < 200:
        return "drift", 1 + (step - 159) / 40
    if step in (145, 150, 155):
        return "fast", .3
    return "normal", 1


def stream(seed):
    rng = Random(seed)
    for step in range(-100, 200):
        kind, factor = scenario(step)
        for name, center in TARGETS.items():
            value = max(1, round(rng.gauss(center, .1 * center) * factor))
            yield step, kind, factor, name, value


def replay(seed):
    monitor = LatencyMonitor()
    forest = LatencyMonitor(slow_only=False)
    histories = defaultdict(list)
    for step, kind, factor, name, value in stream(seed):
        history = histories[name]
        observed, _ = monitor.observe(name, 200, value)
        raw, _ = forest.observe(name, 200, value)
        if step >= 0:
            mid = median(history)
            mad = median(abs(x - mid) for x in history)
            yield dict(seed=seed, target=name, step=step, scenario=kind,
                       incident=factor > 1, production=observed == -1, forest=raw == -1,
                       rolling_mad=value > mid + 3 * max(1, 1.4826 * mad))
        history.append(value)


def metrics(rows, detector):
    counts = Counter(("t" if r[detector] == r["incident"] else "f") +
                     ("p" if r[detector] else "n") for r in rows)
    tp, tn, fp, fn = (counts[key] for key in ("tp", "tn", "fp", "fn"))

    def ratio(x, y):
        return round(x / y, 4) if y else None

    return dict(tp=tp, tn=tn, fp=fp, fn=fn, precision=ratio(tp, tp+fp),
                recall=ratio(tp, tp+fn), false_positive_rate=ratio(fp, fp+tn),
                f1=ratio(2*tp, 2*tp+fp+fn))


def evaluate():
    rows = [row for seed in SEEDS for row in replay(seed)]
    report = dict(seeds=list(SEEDS), targets_ms=TARGETS, warmup_per_target=100, scored=len(rows))
    for detector in ("production", "rolling_mad", "forest"):
        slices = {}
        for kind in sorted({r["scenario"] for r in rows}):
            subset = [r for r in rows if r["scenario"] == kind]
            slices[kind] = dict(alerts=sum(r[detector] for r in subset), observations=len(subset))
        report[detector] = dict(overall=metrics(rows, detector), scenarios=slices,
                                by_target={t: metrics([r for r in rows if r["target"] == t], detector)
                                           for t in TARGETS})
    monitor = LatencyMonitor()
    report["status_checks"] = {str(status): monitor.observe("probe", status, 10)[1]
                               for status in (-1, 0, 429, 503)}
    return report


if __name__ == "__main__":
    print(json.dumps(evaluate(), indent=2))
