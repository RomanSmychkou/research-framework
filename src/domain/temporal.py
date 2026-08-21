import enum
from typing import NamedTuple


class TemporalClassification(enum.Enum):
    LAGGING = "lagging"  # Uses only past observations.
    LEADING = "leading"  # Uses only future observations.

    OVERLAPPING = "overlap"  # Uses both past and future observations.
    # INSTANTANEOUS = "instant"  # Uses neither past nor future observations.


class TemporalRange(NamedTuple):
    """Open temporal window ``(start, end)`` with exclusive boundaries.

        Temporal-range layout:

        (lagging.end, lagging.start) <- NOW -> (leading.start, leading.end)
            lagging_end > lagging_start                              leading_start < leading_end

        ``start=0`` does not include NOW.
    """
    # Millisecond precision.
    start_ms: int
    end_ms: int

    def is_empty(self) -> bool:  # The condition may be refined with the model.
        return self.start_ms == self.end_ms

    def __post_init__(self):
        if self.start_ms < 0 or self.end_ms < 0:
            raise ValueError("TemporalRange: start of window or end of window is less than 0.")

        if self.start_ms > self.end_ms:
            raise ValueError("TemporalRange: start of window is greater than end of window.")


class RelativeTemporalBounds(NamedTuple):
    lagging_bounds: TemporalRange
    leading_bounds: TemporalRange

    def reverse(self) -> "RelativeTemporalBounds":
        return RelativeTemporalBounds(lagging_bounds=self.leading_bounds, leading_bounds=self.lagging_bounds)

    def is_empty(self) -> bool:
        return self.lagging_bounds.is_empty() and self.leading_bounds.is_empty()
