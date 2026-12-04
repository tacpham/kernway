//! Wall-clock helpers — the Unix-epoch "now" every tier reaches for (a token's `iat`,
//! a row's `timestamp`, a cache entry's age) and a calendar formatter for rendering a
//! stored epoch back to a human date. Shared here in the base crate so a controller, a
//! security layer, and a background task all read the same clock instead of each
//! hand-rolling `SystemTime::now().duration_since(UNIX_EPOCH)`.
//!
//! All three "now" readings clamp a pre-epoch clock (a machine set before 1970) to `0`
//! rather than panicking — a wrong-but-monotonic zero beats a crash on a mis-set host.

use std::time::{SystemTime, UNIX_EPOCH};

/// Seconds since the Unix epoch. `0` if the clock is set before 1970.
#[must_use]
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Milliseconds since the Unix epoch. `0` if the clock is set before 1970. Cast to `i64`
/// at the call site when a signed millis timestamp is wanted (`now_millis() as i64`).
#[must_use]
pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Nanoseconds since the Unix epoch (`u128`, so it does not overflow). `0` if the clock is
/// set before 1970. Used where a value needs to be unique-ish per call (e.g. an id suffix).
#[must_use]
pub fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// Render a Unix-epoch **seconds** value as `"Mon D, YYYY"` (e.g. `"Jul 31, 2027"`).
///
/// Accepts an `i64` so a stored timestamp casts in directly; a non-positive input returns
/// an empty string (a missing/zero date renders as nothing, not `"Jan 1, 1970"`). When the
/// value arrives as text that may be an integer or a float (a JSON number like
/// `"4897554600.0"`), parse it as `f64` first: `format_date(s.parse::<f64>().ok()? as i64)`.
#[must_use]
pub fn format_date(epoch_secs: i64) -> String {
    if epoch_secs <= 0 {
        return String::new();
    }
    let (y, m, d) = civil_from_days(epoch_secs.div_euclid(86_400));
    const MON: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    format!("{} {}, {}", MON[(m as usize).clamp(1, 12) - 1], d, y)
}

/// Days since the Unix epoch → `(year, month, day)` in the proleptic Gregorian calendar.
/// Howard Hinnant's `civil_from_days` algorithm — no leap-second or timezone handling,
/// which is exactly right for a stored UTC date.
#[must_use]
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    // `div_euclid` already floors; the C original's `z - 146096` adjustment is for
    // truncating division and, kept here, put dates before year 0 one era off.
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (y + i64::from(m <= 2), m, d)
}

/// `(year, month, day)` → days since the Unix epoch: the inverse of
/// [`civil_from_days`] (Howard Hinnant's `days_from_civil`).
#[must_use]
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let (m, d) = (i64::from(m), i64::from(d));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// A Unix-epoch seconds value as an ISO 8601 date, `YYYY-MM-DD`, in UTC. For a
/// date that belongs to a time zone (a shop's business day), shift first:
/// `iso_date(epoch + offset_secs)`.
#[must_use]
pub fn iso_date(epoch_secs: i64) -> String {
    let (y, m, d) = civil_from_days(epoch_secs.div_euclid(86_400));
    format!("{y:04}-{m:02}-{d:02}")
}

/// A Unix-epoch seconds value as an ISO 8601 / RFC 3339 instant in UTC,
/// `YYYY-MM-DDTHH:MM:SSZ`.
#[must_use]
pub fn iso_datetime(epoch_secs: i64) -> String {
    let secs = epoch_secs.rem_euclid(86_400);
    format!("{}T{:02}:{:02}:{:02}Z", iso_date(epoch_secs), secs / 3600, secs / 60 % 60, secs % 60)
}

fn digits(s: &[u8]) -> Option<i64> {
    if s.is_empty() || !s.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(s.iter().fold(0, |n, &c| n * 10 + i64::from(c - b'0')))
}

/// `YYYY-MM-DD` → days since the epoch; the day must exist in that month.
fn date_days(s: &[u8]) -> Option<i64> {
    if s.len() != 10 || s[4] != b'-' || s[7] != b'-' {
        return None;
    }
    let (y, m, d) = (digits(&s[..4])?, digits(&s[5..7])?, digits(&s[8..10])?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days_in = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&m) || d < 1 || d > days_in[(m - 1) as usize] {
        return None;
    }
    Some(days_from_civil(y, m as u32, d as u32))
}

/// Parse an ISO 8601 date, `YYYY-MM-DD`, to the Unix-epoch seconds of its
/// midnight UTC. `None` for anything else, a 30 February included.
#[must_use]
pub fn parse_iso_date(s: &str) -> Option<i64> {
    date_days(s.as_bytes()).map(|d| d * 86_400)
}

/// Parse an RFC 3339 instant — `YYYY-MM-DDTHH:MM:SS`, optional fraction, then
/// `Z` or `±HH:MM` — to Unix-epoch seconds (a fraction is dropped toward the
/// past). `t`/`z` and a space for `T` are accepted, as RFC 3339 allows; a time
/// without a zone is refused: it names no instant.
#[must_use]
pub fn parse_iso_datetime(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 20 || !matches!(b[10], b'T' | b't' | b' ') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let days = date_days(&b[..10])?;
    let (h, mi, sec) = (digits(&b[11..13])?, digits(&b[14..16])?, digits(&b[17..19])?);
    if h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut rest = &b[19..];
    if rest.first() == Some(&b'.') {
        let n = rest[1..].iter().take_while(|c| c.is_ascii_digit()).count();
        if n == 0 {
            return None;
        }
        rest = &rest[1 + n..];
    }
    let offset = match rest {
        [b'Z' | b'z'] => 0,
        [sign @ (b'+' | b'-'), oh @ .., b':', om1, om2] if oh.len() == 2 => {
            let (oh, om) = (digits(oh)?, digits(&[*om1, *om2])?);
            if oh > 23 || om > 59 {
                return None;
            }
            let o = oh * 3600 + om * 60;
            if *sign == b'+' { o } else { -o }
        }
        _ => return None,
    };
    // A leap second (:60) is read as the next second.
    Some(days * 86_400 + h * 3600 + mi * 60 + sec - offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_readings_are_ordered_and_nonzero() {
        let s = now_secs();
        let ms = now_millis();
        let ns = now_nanos();
        assert!(s > 1_700_000_000, "past a 2023 sanity floor");
        assert!(ms >= s * 1_000);
        assert!(ns >= u128::from(ms) * 1_000_000);
    }

    #[test]
    fn format_date_known_epochs() {
        assert_eq!(format_date(0), ""); // epoch/zero → empty, not "Jan 1, 1970"
        assert_eq!(format_date(-5), ""); // negative → empty
        assert_eq!(format_date(1_817_049_203), "Jul 31, 2027");
        assert_eq!(format_date(4_897_554_600), "Mar 13, 2125"); // VIP-style far-future float source
    }

    #[test]
    fn civil_from_days_epoch_and_leap() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(59), (1970, 3, 1)); // 1970 not a leap year
        assert_eq!(civil_from_days(11_016), (2000, 2, 29)); // 2000 is a leap year
    }

    #[test]
    fn iso_dates_and_instants_round_trip() {
        assert_eq!(iso_date(0), "1970-01-01");
        assert_eq!(iso_datetime(1_733_300_000), "2024-12-04T08:13:20Z");
        assert_eq!(iso_datetime(-1), "1969-12-31T23:59:59Z", "before the epoch");
        for days in [-1_000_000, -1, 0, 11_016, 20_000, 2_932_896] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
            if (0..=9999).contains(&y) {
                assert_eq!(parse_iso_date(&iso_date(days * 86_400)), Some(days * 86_400));
            }
        }
        for t in [0, 1_733_300_000, 951_782_399, 4_102_444_799] {
            assert_eq!(parse_iso_datetime(&iso_datetime(t)), Some(t));
        }
    }

    #[test]
    fn iso_parsing_takes_zones_and_fractions_and_refuses_the_rest() {
        let t = 1_733_300_000;
        assert_eq!(parse_iso_datetime("2024-12-04T15:13:20+07:00"), Some(t));
        assert_eq!(parse_iso_datetime("2024-12-04T03:13:20-05:00"), Some(t));
        assert_eq!(parse_iso_datetime("2024-12-04t08:13:20.999z"), Some(t), "a fraction is dropped");
        assert_eq!(parse_iso_datetime("2024-12-04 08:13:20Z"), Some(t));
        for bad in ["2024-12-04T08:13:20", "2024-12-04", "2024-12-04T24:00:00Z", "2024-12-04T08:13:20+7:00", "2024-12-04T08:13:20.Z", "2024-02-30T00:00:00Z", "x"] {
            assert_eq!(parse_iso_datetime(bad), None, "{bad}");
        }
        assert_eq!(parse_iso_date("2024-02-29"), Some(days_from_civil(2024, 2, 29) * 86_400));
        for bad in ["2023-02-29", "2024-13-01", "2024-00-10", "2024-1-01", "24-01-01", "2024-01-01T00:00:00Z"] {
            assert_eq!(parse_iso_date(bad), None, "{bad}");
        }
    }
}
