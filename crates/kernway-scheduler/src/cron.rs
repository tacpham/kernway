//! Cron expressions: 5 fields (`min hour dom mon dow`) or 6 (`sec min hour dom mon
//! dow`), with `*`, lists, ranges, steps and month/weekday names. When both
//! day-of-month and day-of-week are restricted, a day matching either fires (Vixie
//! cron).

use std::fmt;
use std::str::FromStr;

use crate::zone::{civil_from_days, days_from_civil, Zone};

/// A parsed cron expression. Match it in a zone with [`Cron::in_zone`].
#[derive(Clone, PartialEq, Eq)]
pub struct Cron {
    source: String,
    seconds: u64,
    minutes: u64,
    hours: u32,
    days: u32,
    months: u16,
    weekdays: u8,
    days_any: bool,
    weekdays_any: bool,
}

impl fmt::Debug for Cron {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cron({:?})", self.source)
    }
}

impl fmt::Display for Cron {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.source)
    }
}

const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
const WEEKDAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

impl Cron {
    /// Parse `expr`.
    pub fn parse(expr: &str) -> Result<Self, String> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        let (sec, rest) = match fields.len() {
            5 => ("0", &fields[..]),
            6 => (fields[0], &fields[1..]),
            n => return Err(format!("cron {expr:?}: expected 5 or 6 fields, found {n}")),
        };
        let field = |name: &str, text: &str, lo: u32, hi: u32, names: &[&str]| {
            parse_field(text, lo, hi, names).map_err(|e| format!("cron {expr:?}: {name} field {text:?}: {e}"))
        };
        let (seconds, _) = field("seconds", sec, 0, 59, &[])?;
        let (minutes, _) = field("minutes", rest[0], 0, 59, &[])?;
        let (hours, _) = field("hours", rest[1], 0, 23, &[])?;
        let (days, days_any) = field("day-of-month", rest[2], 1, 31, &[])?;
        let (months, _) = field("month", rest[3], 1, 12, &MONTHS)?;
        let (mut weekdays, weekdays_any) = field("day-of-week", rest[4], 0, 7, &WEEKDAYS)?;
        if weekdays & (1 << 7) != 0 {
            weekdays |= 1; // 7 is Sunday too
        }
        Ok(Self {
            source: expr.trim().to_string(),
            seconds,
            minutes,
            hours: hours as u32,
            days: days as u32,
            months: months as u16,
            weekdays: (weekdays & 0x7f) as u8,
            days_any,
            weekdays_any,
        })
    }

    /// This expression evaluated in `zone`.
    #[must_use]
    pub fn in_zone(self, zone: Zone) -> CronSchedule {
        CronSchedule { cron: self, zone }
    }

    fn day_matches(&self, month: u32, day: u32, weekday: u32) -> bool {
        if self.months & (1 << month) == 0 {
            return false;
        }
        let dom = self.days & (1 << day) != 0;
        let dow = self.weekdays & (1 << weekday) != 0;
        match (self.days_any, self.weekdays_any) {
            (true, true) => true,
            (false, true) => dom,
            (true, false) => dow,
            (false, false) => dom || dow,
        }
    }

    /// The first second of the day at or after `from` (seconds after midnight) that
    /// matches, if any.
    fn first_time_from(&self, from: u32) -> Option<u32> {
        let (fh, fm, fs) = (from / 3600, (from / 60) % 60, from % 60);
        for h in fh..24 {
            if self.hours & (1 << h) == 0 {
                continue;
            }
            let m0 = if h == fh { fm } else { 0 };
            for m in m0..60 {
                if self.minutes & (1 << m) == 0 {
                    continue;
                }
                let s0 = if h == fh && m == fm { fs } else { 0 };
                if let Some(s) = (s0..60).find(|s| self.seconds & (1 << s) != 0) {
                    return Some(h * 3600 + m * 60 + s);
                }
            }
        }
        None
    }
}

impl FromStr for Cron {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        Cron::parse(s)
    }
}

/// Parse one field into a bit set over `lo..=hi`; also whether it was `*`.
fn parse_field(text: &str, lo: u32, hi: u32, names: &[&str]) -> Result<(u64, bool), String> {
    let value = |s: &str| -> Result<u32, String> {
        if let Some(i) = names.iter().position(|n| n.eq_ignore_ascii_case(s)) {
            // Months are 1-based, weekdays 0-based.
            return Ok(if names.len() == 12 { i as u32 + 1 } else { i as u32 });
        }
        let v: u32 = s.parse().map_err(|_| format!("{s:?} is not a number"))?;
        if v < lo || v > hi {
            return Err(format!("{v} is outside {lo}..={hi}"));
        }
        Ok(v)
    };
    let mut bits = 0u64;
    let any = text == "*" || text == "?";
    for item in text.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((r, s)) => (r, s.parse::<u32>().ok().filter(|s| *s > 0).ok_or_else(|| format!("bad step in {item:?}"))?),
            None => (item, 1),
        };
        let (start, end) = if range == "*" || range == "?" {
            (lo, hi)
        } else if let Some((a, b)) = range.split_once('-') {
            let (a, b) = (value(a)?, value(b)?);
            if a > b {
                return Err(format!("range {a}-{b} runs backwards"));
            }
            (a, b)
        } else {
            let a = value(range)?;
            // `a/step` means from a to the end.
            (a, if item.contains('/') { hi } else { a })
        };
        let mut v = start;
        while v <= end {
            bits |= 1 << v;
            v += step;
        }
    }
    if bits == 0 {
        return Err("matches nothing".into());
    }
    Ok((bits, any))
}

/// A cron expression in a time zone: what a job's schedule is.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    cron: Cron,
    zone: Zone,
}

impl CronSchedule {
    /// The first fire time strictly after the Unix instant `after` (seconds), searching
    /// up to five years ahead; `None` if the expression never matches (`0 0 30 2 *`).
    #[must_use]
    pub fn next_after(&self, after: i64) -> Option<i64> {
        let from = after + 1;
        let civil = from + i64::from(self.zone.offset_at(from));
        let first_day = civil.div_euclid(86_400);
        let first_secs = civil.rem_euclid(86_400) as u32;
        for day in first_day..first_day + 5 * 366 {
            let (_, month, dom) = civil_from_days(day);
            let weekday = (day + 4).rem_euclid(7) as u32;
            if !self.cron.day_matches(month, dom, weekday) {
                continue;
            }
            let mut t = if day == first_day { first_secs } else { 0 };
            while let Some(secs) = self.cron.first_time_from(t) {
                let utc = self.zone.resolve(day * 86_400 + i64::from(secs));
                if utc > after {
                    return Some(utc);
                }
                // Mapped back before `after` (a repeated hour): try the next match.
                t = secs + 1;
                if t >= 86_400 {
                    break;
                }
            }
        }
        None
    }

    /// The expression.
    #[must_use]
    pub fn cron(&self) -> &Cron {
        &self.cron
    }

    /// The zone.
    #[must_use]
    pub fn zone(&self) -> &Zone {
        &self.zone
    }
}

/// Midnight UTC of `y-m-d`, plus `h:m:s` — for tests and callers building instants.
#[must_use]
pub fn utc_instant(y: i64, m: u32, d: u32, h: u32, min: u32, s: u32) -> i64 {
    days_from_civil(y, m, d) * 86_400 + i64::from(h * 3600 + min * 60 + s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zone::Zone;

    fn next(expr: &str, zone: Zone, after: i64) -> Option<i64> {
        Cron::parse(expr).unwrap().in_zone(zone).next_after(after)
    }

    #[test]
    fn parses_fields_names_ranges_and_steps() {
        let c = Cron::parse("*/15 9-17 * JAN,jul mon-fri").unwrap();
        assert_eq!(c.minutes, (1 << 0) | (1 << 15) | (1 << 30) | (1 << 45));
        assert_eq!(c.hours, (9..=17).fold(0, |b, h| b | (1 << h)));
        assert_eq!(c.months, (1 << 1) | (1 << 7));
        assert_eq!(c.weekdays, 0b0111110);
        assert_eq!(Cron::parse("0 0 * * 7").unwrap().weekdays, 1, "7 is Sunday");
        assert_eq!(Cron::parse("30 0 0 * * *").unwrap().seconds, 1 << 30, "six fields: seconds first");
        for bad in ["", "* * * *", "61 * * * *", "* * * 13 *", "5-1 * * * *", "*/0 * * * *", "x * * * *"] {
            assert!(Cron::parse(bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn next_fire_in_utc() {
        let t = utc_instant(2026, 12, 1, 10, 7, 30);
        assert_eq!(next("*/15 * * * *", Zone::Utc, t), Some(utc_instant(2026, 12, 1, 10, 15, 0)));
        assert_eq!(next("0 2 * * *", Zone::Utc, t), Some(utc_instant(2026, 12, 2, 2, 0, 0)));
        // Strictly after: at exactly a fire time, the next one.
        let at = utc_instant(2026, 12, 2, 2, 0, 0);
        assert_eq!(next("0 2 * * *", Zone::Utc, at), Some(utc_instant(2026, 12, 3, 2, 0, 0)));
        // Leap day only.
        assert_eq!(next("0 0 29 2 *", Zone::Utc, t), Some(utc_instant(2028, 2, 29, 0, 0, 0)));
        assert_eq!(next("0 0 30 2 *", Zone::Utc, t), None, "February 30th never comes");
    }

    #[test]
    fn day_of_month_or_day_of_week() {
        // The 1st of the month OR any Monday (Vixie semantics). 2026-12-01 is a Tuesday.
        let t = utc_instant(2026, 12, 1, 12, 0, 0);
        assert_eq!(next("0 0 1 * mon", Zone::Utc, t), Some(utc_instant(2026, 12, 7, 0, 0, 0)), "next Monday first");
        assert_eq!(next("0 0 * * mon", Zone::Utc, t), Some(utc_instant(2026, 12, 7, 0, 0, 0)));
        assert_eq!(next("0 0 1 * *", Zone::Utc, t), Some(utc_instant(2027, 1, 1, 0, 0, 0)));
    }

    #[test]
    fn wall_clock_in_a_zone_with_dst() {
        let ny = Zone::Named(std::sync::Arc::new(crate::zone::TzData::parse("test", &posix_only_tzif("EST5EDT,M3.2.0,M11.1.0")).unwrap()));
        // 2 am New York in winter is 07:00Z, in summer 06:00Z.
        assert_eq!(next("0 2 * * *", ny.clone(), utc_instant(2026, 1, 10, 0, 0, 0)), Some(utc_instant(2026, 1, 10, 7, 0, 0)));
        assert_eq!(next("0 2 * * *", ny.clone(), utc_instant(2026, 7, 10, 0, 0, 0)), Some(utc_instant(2026, 7, 10, 6, 0, 0)));
        // Spring forward (2026-03-08): 02:30 does not exist, runs at 03:30 EDT = 07:30Z.
        assert_eq!(next("30 2 * * *", ny.clone(), utc_instant(2026, 3, 8, 0, 0, 0)), Some(utc_instant(2026, 3, 8, 7, 30, 0)));
        // Fall back (2026-11-01): 01:30 happens twice; runs once, at the first (05:30Z)…
        let first = next("30 1 * * *", ny.clone(), utc_instant(2026, 11, 1, 0, 0, 0)).unwrap();
        assert_eq!(first, utc_instant(2026, 11, 1, 5, 30, 0));
        // …and the next run is the following day, not the repeated 01:30 EST.
        assert_eq!(next("30 1 * * *", ny, first), Some(utc_instant(2026, 11, 2, 6, 30, 0)));
    }

    #[test]
    fn fixed_offsets() {
        let hcm = Zone::fixed(7 * 3600);
        // 08:00 in UTC+7 is 01:00Z.
        assert_eq!(next("0 8 * * *", hcm, utc_instant(2026, 12, 1, 0, 0, 0)), Some(utc_instant(2026, 12, 1, 1, 0, 0)));
    }

    /// A minimal TZif v2 file with no transitions, only a footer rule.
    fn posix_only_tzif(rule: &str) -> Vec<u8> {
        let header = |counts: [u32; 6]| {
            let mut h = b"TZif2".to_vec();
            h.extend_from_slice(&[0; 15]);
            for c in counts {
                h.extend_from_slice(&c.to_be_bytes());
            }
            h
        };
        // One type (EST, -5h), one abbreviation char block "EST\0".
        let types = |out: &mut Vec<u8>| {
            out.extend_from_slice(&(-5 * 3600i32).to_be_bytes());
            out.extend_from_slice(&[0, 0]);
            out.extend_from_slice(b"EST\0");
        };
        let mut f = header([0, 0, 0, 0, 1, 4]);
        types(&mut f);
        f.extend(header([0, 0, 0, 0, 1, 4]));
        types(&mut f);
        f.push(b'\n');
        f.extend_from_slice(rule.as_bytes());
        f.push(b'\n');
        f
    }
}
