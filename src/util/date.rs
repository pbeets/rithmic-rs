//! UTC calendar-date helpers for Rithmic's `YYYYMMDD` daily/weekly windows.

use crate::error::RithmicError;

const DAY: i64 = 24 * 60 * 60;

/// Convert Unix seconds (UTC) to a `YYYYMMDD` date integer.
///
/// Uses Howard Hinnant's civil-date algorithm; no chrono dependency.
pub fn unix_to_yyyymmdd(secs: i32) -> i32 {
    let z = i64::from(secs).div_euclid(DAY) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);

    (year * 10_000 + month * 100 + day) as i32
}

/// Alias for [`unix_to_yyyymmdd`].
pub fn yyyymmdd_from_unix(secs: i32) -> i32 {
    unix_to_yyyymmdd(secs)
}

/// Convert a valid UTC `YYYYMMDD` date integer to Unix seconds at 00:00 UTC.
pub fn yyyymmdd_to_unix(date: i32) -> Result<i32, RithmicError> {
    if !is_yyyymmdd(date) {
        return Err(RithmicError::InvalidArgument(format!(
            "invalid YYYYMMDD date: {date}"
        )));
    }

    let year = i64::from(date / 10_000);
    let month = i64::from((date / 100) % 100);
    let day = i64::from(date % 100);

    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 }.div_euclid(400);
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    i32::try_from(days * DAY)
        .map_err(|_| RithmicError::InvalidArgument(format!("YYYYMMDD date out of range: {date}")))
}

/// Whether `value` is a valid Gregorian `YYYYMMDD` integer.
pub fn is_yyyymmdd(value: i32) -> bool {
    if !(10_000_000..=99_999_999).contains(&value) {
        return false;
    }

    let year = value / 10_000;
    let month = (value / 100) % 100;
    let day = value % 100;

    if !(1..=12).contains(&month) || day < 1 {
        return false;
    }

    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };

    day <= max_day
}

/// Add `days` calendar days to a `YYYYMMDD` date.
pub fn add_days(date: i32, days: i32) -> Result<i32, RithmicError> {
    let secs = yyyymmdd_to_unix(date)?;
    let shifted = secs
        .checked_add(days.checked_mul(DAY as i32).ok_or_else(|| {
            RithmicError::InvalidArgument(format!("date shift overflow for {date} + {days}"))
        })?)
        .ok_or_else(|| {
            RithmicError::InvalidArgument(format!("date shift overflow for {date} + {days}"))
        })?;

    Ok(unix_to_yyyymmdd(shifted))
}

/// Normalize a daily/weekly window bound: leave a `YYYYMMDD` value alone,
/// otherwise convert Unix seconds to UTC `YYYYMMDD`.
pub fn normalize_date_bound(value: i32) -> Result<i32, RithmicError> {
    if is_yyyymmdd(value) {
        return Ok(value);
    }

    if value > 0 {
        let date = unix_to_yyyymmdd(value);

        if is_yyyymmdd(date) {
            return Ok(date);
        }
    }

    Err(RithmicError::InvalidArgument(format!(
        "not a YYYYMMDD date or positive Unix timestamp: {value}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_trip_dates() {
        for (secs, date) in [
            (0, 19_700_101),
            (1_750_000_000, 20_250_615),
            (1_792_944_000, 20_261_025),
        ] {
            let computed = unix_to_yyyymmdd(secs);
            assert_eq!(computed, date, "for {secs}");
            let back = yyyymmdd_to_unix(computed).unwrap();
            assert_eq!(unix_to_yyyymmdd(back), computed);
        }
    }

    #[test]
    fn validates_calendar_dates() {
        assert!(is_yyyymmdd(20_260_914));
        assert!(is_yyyymmdd(20_240_229));
        assert!(!is_yyyymmdd(20_250_229));
        assert!(!is_yyyymmdd(20_261_301));
        assert!(!is_yyyymmdd(1_750_000_000));
    }

    #[test]
    fn adds_days_across_month_and_year() {
        assert_eq!(add_days(20_261_231, 1).unwrap(), 20_270_101);
        assert_eq!(add_days(20_240_228, 1).unwrap(), 20_240_229);
        assert_eq!(add_days(20_250_301, -1).unwrap(), 20_250_228);
    }

    #[test]
    fn normalizes_unix_or_date_bounds() {
        assert_eq!(normalize_date_bound(20_260_914).unwrap(), 20_260_914);
        assert_eq!(
            normalize_date_bound(1_750_000_000).unwrap(),
            unix_to_yyyymmdd(1_750_000_000)
        );
        assert!(normalize_date_bound(-1).is_err());
    }
}
