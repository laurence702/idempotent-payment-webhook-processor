"""Fixtures shared by unit and integration tests."""

import pytest
from prometheus_client import REGISTRY


class MetricSnapshot:
    """Counters are process-wide and accumulate across tests, so tests assert on deltas."""

    def __init__(self) -> None:
        self.before = self._read()

    @staticmethod
    def _read() -> dict[tuple[str, tuple], float]:
        values: dict[tuple[str, tuple], float] = {}
        for family in REGISTRY.collect():
            if not family.name.startswith("webhook_"):
                continue
            for sample in family.samples:
                values[(sample.name, tuple(sorted(sample.labels.items())))] = sample.value
        return values

    def delta(self, name: str, **labels: str) -> float:
        key = (name, tuple(sorted(labels.items())))
        return self._read().get(key, 0.0) - self.before.get(key, 0.0)

    def changed(self) -> dict[str, float]:
        """Every counter sample that moved since the snapshot, as ``name{k=v}`` -> delta."""
        after = self._read()
        moved = {}
        for key, value in after.items():
            name, labels = key
            if not name.endswith("_total"):
                continue
            diff = value - self.before.get(key, 0.0)
            if diff:
                label_text = ",".join(f"{k}={v}" for k, v in labels)
                moved[f"{name}{{{label_text}}}" if labels else name] = diff
        return moved


@pytest.fixture
def metric_snapshot():
    """``snap = metric_snapshot()`` then ``snap.changed()`` or ``snap.delta(name, **labels)``."""
    return MetricSnapshot
