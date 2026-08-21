//! CLI time bounds matching Python `quant_system.time_formatting` / `cli_helpers`.
//!
//! - `--start`: inclusive UTC lower bound
//! - `--end`: exclusive UTC upper bound
//!
//! Accepts ISO-8601 (with optional `Z` / offset) and epoch-ms integers.

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, TimeZone, Utc};

/// Result of classifying a timestamp against a [`TimeWindow`].
///
/// Assumes input rows are sorted by ascending `ts` within a file: once
/// [`PastEnd`](TsFilter::PastEnd) is seen, the rest of the file can be skipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TsFilter {
    Keep,
    /// `ts < start` — skip row, keep scanning (prefix before the window).
    SkipBeforeStart,
    /// `ts >= end` — stop the file (suffix after the window).
    PastEnd,
}

/// Half-open time filter: `start_ms <= ts < end_ms` (missing bound = unbounded).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimeWindow {
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
}

impl TimeWindow {
    pub fn new(start_ms: Option<i64>, end_ms: Option<i64>) -> Result<Self> {
        if let (Some(s), Some(e)) = (start_ms, end_ms) {
            if s >= e {
                bail!("--start must be < --end (end is exclusive)");
            }
        }
        Ok(Self { start_ms, end_ms })
    }

    /// Parse CLI `--start` / `--end` strings (same formats as Python extractors).
    pub fn parse(start: Option<&str>, end: Option<&str>) -> Result<Self> {
        let start_ms = match start.map(str::trim).filter(|s| !s.is_empty()) {
            None => None,
            Some(s) => Some(parse_cli_bound_ms(s).map_err(|e| anyhow!("--start: {e}"))?),
        };
        let end_ms = match end.map(str::trim).filter(|s| !s.is_empty()) {
            None => None,
            Some(s) => Some(parse_cli_bound_ms(s).map_err(|e| anyhow!("--end: {e}"))?),
        };
        Self::new(start_ms, end_ms)
    }

    #[inline]
    pub fn is_unbounded(self) -> bool {
        self.start_ms.is_none() && self.end_ms.is_none()
    }

    #[inline]
    pub fn contains(self, ts_ms: i64) -> bool {
        matches!(self.classify_ts(ts_ms), TsFilter::Keep)
    }

    /// Classify `ts_ms` for keep / skip-prefix / stop-file (sorted ascending).
    #[inline]
    pub fn classify_ts(self, ts_ms: i64) -> TsFilter {
        if let Some(s) = self.start_ms {
            if ts_ms < s {
                return TsFilter::SkipBeforeStart;
            }
        }
        if let Some(e) = self.end_ms {
            if ts_ms >= e {
                return TsFilter::PastEnd;
            }
        }
        TsFilter::Keep
    }

    /// Whether half-open coverage `[file_start_ms, file_end_ms)` can intersect this window.
    #[inline]
    pub fn overlaps_range(self, file_start_ms: i64, file_end_ms: i64) -> bool {
        if file_start_ms >= file_end_ms {
            return false;
        }
        if let Some(s) = self.start_ms {
            if file_end_ms <= s {
                return false;
            }
        }
        if let Some(e) = self.end_ms {
            if file_start_ms >= e {
                return false;
            }
        }
        true
    }

    /// True if every timestamp in `[range_start_ms, range_end_ms)` is inside this window.
    #[inline]
    pub fn fully_covers(self, range_start_ms: i64, range_end_ms: i64) -> bool {
        if range_start_ms >= range_end_ms {
            return true;
        }
        if let Some(s) = self.start_ms {
            if s > range_start_ms {
                return false;
            }
        }
        if let Some(e) = self.end_ms {
            if e < range_end_ms {
                return false;
            }
        }
        true
    }

    /// Per-row filter for a file with known name coverage.
    /// Returns unbounded (no row checks) when the CLI window is empty or the file
    /// lies entirely inside the window — hot path stays branch-light.
    #[inline]
    pub fn row_filter_for_coverage(self, coverage: Option<(i64, i64)>) -> Self {
        if self.is_unbounded() {
            return Self::default();
        }
        if let Some((lo, hi)) = coverage {
            if self.fully_covers(lo, hi) {
                return Self::default();
            }
        }
        self
    }
}

/// Mirror of Python `parse_start_ms` (+ epoch-ms convenience).
pub fn parse_cli_bound_ms(s: &str) -> Result<i64> {
    let v = s.trim();
    if v.is_empty() {
        bail!("empty datetime");
    }
    if let Ok(ms) = v.parse::<i64>() {
        return Ok(ms);
    }

    // Trailing Z → +00:00 (Python fromisoformat).
    let owned_z;
    let v = if let Some(rest) = v.strip_suffix('Z').or_else(|| v.strip_suffix('z')) {
        owned_z = format!("{rest}+00:00");
        owned_z.as_str()
    } else {
        v
    };

    if let Ok(dt) = DateTime::parse_from_rfc3339(v) {
        return Ok(dt.with_timezone(&Utc).timestamp_millis());
    }
    let owned_t = v.replacen(' ', "T", 1);
    if owned_t.as_str() != v {
        if let Ok(dt) = DateTime::parse_from_rfc3339(&owned_t) {
            return Ok(dt.with_timezone(&Utc).timestamp_millis());
        }
    }

    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%:z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(v, fmt) {
            return Ok(dt.with_timezone(&Utc).timestamp_millis());
        }
    }

    // Naive → UTC. Strip a trailing numeric timezone if present (…+00:00 / …-05:00).
    let naive = strip_trailing_numeric_offset(v).replace('T', " ");
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(&naive, fmt) {
            return Ok(Utc.from_utc_datetime(&dt).timestamp_millis());
        }
        if fmt == "%Y-%m-%d" {
            if let Ok(d) = NaiveDate::parse_from_str(&naive, fmt) {
                let dt = d.and_hms_opt(0, 0, 0).unwrap();
                return Ok(Utc.from_utc_datetime(&dt).timestamp_millis());
            }
        }
    }
    bail!("cannot parse {s:?} (expected ISO-8601 or epoch-ms)");
}

/// Drop a trailing `±HH:MM` / `±HHMM` timezone from an otherwise-parseable timestamp.
fn strip_trailing_numeric_offset(v: &str) -> &str {
    // Find last + or - that looks like a timezone (has ':' after it, or 4 digits).
    let bytes = v.as_bytes();
    for i in (1..bytes.len()).rev() {
        if bytes[i] != b'+' && bytes[i] != b'-' {
            continue;
        }
        // Must be after a time component (there is a ':' before this sign).
        if !v[..i].contains(':') {
            continue;
        }
        let tz = &v[i + 1..];
        let ok = matches!(tz.len(), 4 | 5)
            && tz.chars().all(|c| c.is_ascii_digit() || c == ':');
        if ok {
            return v[..i].trim_end();
        }
    }
    v
}

/// UTC half-open coverage of a calendar day: `[day, next_day)`.
pub fn utc_day_range_ms(year: i32, month: u32, day: u32) -> Result<(i64, i64)> {
    let d = NaiveDate::from_ymd_opt(year, month, day)
        .ok_or_else(|| anyhow!("invalid date {year:04}-{month:02}-{day:02}"))?;
    let start = Utc.from_utc_datetime(&d.and_hms_opt(0, 0, 0).unwrap());
    let end = start + Duration::days(1);
    Ok((start.timestamp_millis(), end.timestamp_millis()))
}

/// UTC half-open coverage of a calendar month: `[month, next_month)`.
pub fn utc_month_range_ms(year: i32, month: u32) -> Result<(i64, i64)> {
    let d = NaiveDate::from_ymd_opt(year, month, 1)
        .ok_or_else(|| anyhow!("invalid month {year:04}-{month:02}"))?;
    let start = Utc.from_utc_datetime(&d.and_hms_opt(0, 0, 0).unwrap());
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let end_d = NaiveDate::from_ymd_opt(ny, nm, 1).unwrap();
    let end = Utc.from_utc_datetime(&end_d.and_hms_opt(0, 0, 0).unwrap());
    Ok((start.timestamp_millis(), end.timestamp_millis()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_date_and_exclusive_end() {
        let w = TimeWindow::parse(Some("2025-08-27"), Some("2025-08-28")).unwrap();
        let (day0, day1) = utc_day_range_ms(2025, 8, 27).unwrap();
        assert!(w.contains(day0));
        assert!(!w.contains(day1));
        assert!(w.overlaps_range(day0, day1));
        assert!(!w.overlaps_range(day1, day1 + 86_400_000));
    }

    #[test]
    fn z_suffix() {
        let ms = parse_cli_bound_ms("2025-08-27T00:00:00Z").unwrap();
        assert_eq!(ms, utc_day_range_ms(2025, 8, 27).unwrap().0);
    }

    #[test]
    fn row_filter_elided_when_file_fully_inside() {
        let w = TimeWindow::parse(Some("2025-08-01"), Some("2025-09-01")).unwrap();
        let day = utc_day_range_ms(2025, 8, 15).unwrap();
        assert!(w.fully_covers(day.0, day.1));
        assert!(w.row_filter_for_coverage(Some(day)).is_unbounded());
        let partial = TimeWindow::parse(Some("2025-08-15T12:00:00Z"), Some("2025-08-16")).unwrap();
        assert!(!partial.fully_covers(day.0, day.1));
        assert!(!partial.row_filter_for_coverage(Some(day)).is_unbounded());
    }

    #[test]
    fn classify_past_end() {
        let w = TimeWindow::parse(Some("2025-08-15"), Some("2025-08-16")).unwrap();
        let (day0, day1) = utc_day_range_ms(2025, 8, 15).unwrap();
        assert_eq!(w.classify_ts(day0), TsFilter::Keep);
        assert_eq!(w.classify_ts(day1), TsFilter::PastEnd);
        assert_eq!(w.classify_ts(day0 - 1), TsFilter::SkipBeforeStart);
    }
}
