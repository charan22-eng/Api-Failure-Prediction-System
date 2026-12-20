"""Bounded, per-target baselines. Errors are classified before model training."""
from collections import OrderedDict, deque
from threading import Lock
from statistics import median

from sklearn.ensemble import IsolationForest


class LatencyMonitor:
    def __init__(self, capacity=128, *, slow_only=True):
        self.slow_only = slow_only
        self.capacity = capacity
        self.targets = OrderedDict()
        self.lock = Lock()

    @staticmethod
    def _slow(history, latency):
        center = median(row[0] for row in history)
        mad = median(abs(row[0] - center) for row in history)
        return latency > center + 3 * max(1, 1.4826 * mad)

    def _predict(self, model, history, latency):
        # A slowdown alert requires both tests. Reject ordinary readings
        # cheaply while retaining them in the training window below.
        if self.slow_only and not self._slow(history, latency):
            return 1
        return int(model.predict([[latency]])[0])

    def observe(self, name, status, latency):
        if status == -1:
            return -1, "timeout"
        if status == 0:
            return -1, "transport"
        if not 200 <= status < 300:
            return -1, "http"
        with self.lock:
            if name not in self.targets:
                if len(self.targets) >= self.capacity:
                    self.targets.popitem(last=False)
                self.targets[name] = [deque(maxlen=1000), 0, None]
            self.targets.move_to_end(name)
            history, count, model = self.targets[name]
            # Score against prior samples, never the point currently being classified.
            score = self._predict(model, history, latency) if model is not None else 1
            history.append([latency])
            count += 1
            if count == 50 or count % 100 == 0:
                model = IsolationForest(contamination=0.05, random_state=42).fit(list(history))
            self.targets[name] = [history, count, model]
            return score, "latency" if score == -1 else "normal" if count > 50 else "warmup"

    def summary(self):
        with self.lock:
            trained = sum(model is not None for _, _, model in self.targets.values())
            return {"model_trained": trained > 0, "trained_targets": trained,
                    "tracked_targets": len(self.targets),
                    "data_points": sum(len(history) for history, _, _ in self.targets.values())}
