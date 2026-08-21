//! UTC YYYYMM from epoch-ms (Howard Hinnant civil_from_days — no chrono objects).

/// UTC YYYYMM as `yyyymm` integer (e.g. 202508).
#[inline]
pub fn yyyymm_u32_from_ms(ts_ms: i64) -> u32 {
    let z = ts_ms / 86_400_000 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = mp + if mp < 10 { 3 } else { -9 };
    if month <= 2 {
        y += 1;
    }
    (y as u32) * 100 + (month as u32)
}

/// UTC YYYYMM from epoch-ms.
pub fn yyyymm_from_ms(ts_ms: i64) -> String {
    format!("{:06}", yyyymm_u32_from_ms(ts_ms))
}

fn utc_yyyymm_start_ms(year: i64, month: i64) -> i64 {
    let mut y = year;
    let mut m = month;
    if m <= 2 {
        y -= 1;
        m += 9;
    } else {
        m -= 3;
    }
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * m + 2) / 5;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    days * 86_400_000
}

/// Amortize YYYYMM over long runs of same-month timestamps.
#[derive(Debug, Default)]
pub struct YyyymmCursor {
    yyyymm: String,
    yyyymm_u: u32,
    start_ms: i64,
    end_ms: i64,
}

impl YyyymmCursor {
    pub fn new() -> Self {
        Self {
            yyyymm: String::new(),
            yyyymm_u: 0,
            start_ms: 0,
            end_ms: -1,
        }
    }

    pub fn of(&mut self, ts_ms: i64) -> &str {
        let _ = self.of_u32(ts_ms);
        &self.yyyymm
    }

    /// Amortized YYYYMM as `u32` (no per-row string formatting on hit).
    #[inline]
    pub fn of_u32(&mut self, ts_ms: i64) -> u32 {
        if self.start_ms <= ts_ms && ts_ms < self.end_ms {
            return self.yyyymm_u;
        }
        let yyyymm_u = yyyymm_u32_from_ms(ts_ms);
        let y = (yyyymm_u / 100) as i64;
        let m = (yyyymm_u % 100) as i64;
        self.start_ms = utc_yyyymm_start_ms(y, m);
        self.end_ms = if m == 12 {
            utc_yyyymm_start_ms(y + 1, 1)
        } else {
            utc_yyyymm_start_ms(y, m + 1)
        };
        self.yyyymm_u = yyyymm_u;
        self.yyyymm = format!("{yyyymm_u:06}");
        yyyymm_u
    }
}

/// Cursor that stores YYYYMM as `u32` only (hot path).
#[derive(Debug, Default)]
pub struct YyyymmCursorU32 {
    yyyymm: u32,
    start_ms: i64,
    end_ms: i64,
}

impl YyyymmCursorU32 {
    pub fn new() -> Self {
        Self {
            yyyymm: 0,
            start_ms: 0,
            end_ms: -1,
        }
    }

    #[inline]
    pub fn of(&mut self, ts_ms: i64) -> u32 {
        if self.start_ms <= ts_ms && ts_ms < self.end_ms {
            return self.yyyymm;
        }
        let yyyymm_u = yyyymm_u32_from_ms(ts_ms);
        let y = (yyyymm_u / 100) as i64;
        let m = (yyyymm_u % 100) as i64;
        self.start_ms = utc_yyyymm_start_ms(y, m);
        self.end_ms = if m == 12 {
            utc_yyyymm_start_ms(y + 1, 1)
        } else {
            utc_yyyymm_start_ms(y, m + 1)
        };
        self.yyyymm = yyyymm_u;
        yyyymm_u
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_ms() {
        // 2025-05-01 00:00:00 UTC
        assert_eq!(yyyymm_from_ms(1_746_057_600_000), "202505");
    }
}
