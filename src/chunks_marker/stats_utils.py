from __future__ import annotations


def dist_stats(values: list[int]) -> dict[str, float]:
    if not values:
        return {"min": 0.0, "max": 0.0, "mean": 0.0, "median": 0.0, "std": 0.0}
    n = len(values)
    vmin = float(min(values))
    vmax = float(max(values))
    mean_v = sum(values) / n
    if n % 2:
        median_v = float(sorted(values)[n // 2])
    else:
        ordered = sorted(values)
        median_v = (ordered[n // 2 - 1] + ordered[n // 2]) / 2.0
    if n >= 2:
        std_v = (sum((x - mean_v) ** 2 for x in values) / (n - 1)) ** 0.5
    else:
        std_v = 0.0
    return {
        "min": vmin,
        "max": vmax,
        "mean": float(mean_v),
        "median": median_v,
        "std": float(std_v),
    }
