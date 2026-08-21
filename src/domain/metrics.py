from __future__ import annotations


class MetricAccum:
    """Moment accumulator for feature metrics (pearson / IR / TP-FP).

    Blocked until the metrics stage exists. Construction and use both fail.
    """

    def __init__(self, n: int = 0) -> None:
        raise NotImplementedError(
            "MetricAccum is not implemented; metrics stage has no owner yet"
        )

    def merge(self, other: MetricAccum) -> None:
        raise NotImplementedError(
            "MetricAccum is not implemented; metrics stage has no owner yet"
        )
