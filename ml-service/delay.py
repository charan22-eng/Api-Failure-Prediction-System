"""Count observations until the first alert in each labeled incident."""
from collections import defaultdict
from statistics import median
import json


def detection_delays(rows, detector):
    streams = defaultdict(list)
    for row in rows:
        streams[row["seed"], row["target"]].append(row)
    episodes = defaultdict(list)
    for stream in streams.values():
        previous = None
        for row in stream:
            if previous and previous["step"] >= row["step"]:
                raise ValueError("Each target must be chronological")
            if row["incident"]:
                group = episodes[row["scenario"]]
                if (not previous or not previous["incident"]
                        or previous["scenario"] != row["scenario"]
                        or previous["step"] + 1 != row["step"]):
                    start = row["step"]
                    group.append(None)
                if row[detector] and group[-1] is None:
                    group[-1] = row["step"] - start
            previous = row

    report = {}
    for name, delays in sorted(episodes.items()):
        observed = [d for d in delays if d is not None]
        report[name] = dict(episodes=len(delays), missed=delays.count(None),
                            median_steps=median(observed) if observed else None,
                            max_steps=max(observed, default=None))
    return report


if __name__ == "__main__":
    from evaluate import SEEDS, replay

    rows = [row for seed in SEEDS for row in replay(seed)]
    print(json.dumps({d: detection_delays(rows, d)
                      for d in ("production", "rolling_mad", "forest")}, indent=2))
