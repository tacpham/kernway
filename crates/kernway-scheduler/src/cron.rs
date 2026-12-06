//! Cron expressions: 5 fields (`min hour dom mon dow`) or 6 (`sec min hour dom mon
//! dow`), with `*`, lists, ranges, steps and month/weekday names. When both
//! day-of-month and day-of-week are restricted, a day matching either fires (Vixie
//! cron).
//!
//! The day fields also take the Quartz extensions, alone or in a list with
//! ordinary values:
//!
//! | Field        | Item   | Means                                                   |
//! |--------------|--------|---------------------------------------------------------|
//! | day-of-month | `L`    | the last day of the month                               |
//! | day-of-month | `L-3`  | three days before the last                              |
//! | day-of-month | `15W`  | the weekday (Mon–Fri) nearest the 15th, in the same month |
//! | day-of-month | `LW`   | the last weekday of the month                           |
//! | day-of-week  | `5L`   | the last Friday of the month (`friL` too)               |
//! | day-of-week  | `1#2`  | the second Monday of the month (`mon#2` too)            |
//!
//! `0 18 L * *` runs at 18:00 on the last day of every month; `0 9 * * mon#1`
//! on the first Monday.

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
    /// `L`, `L-n`, `nW`, `LW` items of the day-of-month field.
    day_rules: Vec<DayRule>,
    /// `dL`, `d#n` items of the day-of-week field.
    weekday_rules: Vec<WeekdayRule>,
}

/// A day-of-month item relative to the month's end or to weekdays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DayRule {
    /// `L` (0) or `L-n`: n days before the last day.
    BeforeLast(u32),
    /// `nW`: the weekday nearest day n, without leaving the month.
    NearestWeekday(u32),
    /// `LW`: the last Monday–Friday of the month.
    LastWeekday,
}

/// A day-of-week item counted within the month.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WeekdayRule {
    /// `dL`: the last weekday d (0 = Sunday) of the month.
    Last(u32),
    /// `d#n`: the nth weekday d of the month (n in 1..=5).
    Nth(u32, u32),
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
        let (day_rules, plain_days) =
            day_rules(rest[2]).map_err(|e| format!("cron {expr:?}: day-of-month field {:?}: {e}", rest[2]))?;
        let (days, days_any) = match plain_days {
            Some(text) => field("day-of-month", &text, 1, 31, &[])?,
            None => (0, false),
        };
        let (months, _) = field("month", rest[3], 1, 12, &MONTHS)?;
        let (weekday_rules, plain_weekdays) =
            weekday_rules(rest[4]).map_err(|e| format!("cron {expr:?}: day-of-week field {:?}: {e}", rest[4]))?;
        let (mut weekdays, weekdays_any) = match plain_weekdays {
            Some(text) => field("day-of-week", &text, 0, 7, &WEEKDAYS)?,
            None => (0, false),
        };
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
            days_any: days_any && day_rules.is_empty(),
            weekdays_any: weekdays_any && weekday_rules.is_empty(),
            day_rules,
            weekday_rules,
        })
    }

    /// This expression evaluated in `zone`.
    #[must_use]
    pub fn in_zone(self, zone: Zone) -> CronSchedule {
        CronSchedule { cron: self, zone }
    }

    fn day_matches(&self, year: i64, month: u32, day: u32, weekday: u32) -> bool {
        if self.months & (1 << month) == 0 {
            return false;
        }
        let last = days_in_month(year, month);
        let dom = self.days & (1 << day) != 0 || self.day_rules.iter().any(|r| r.matches(day, weekday, last));
        let dow = self.weekdays & (1 << weekday) != 0 || self.weekday_rules.iter().any(|r| r.matches(day, weekday, last));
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

impl DayRule {
    /// Whether `day` (a `weekday`, in a month of `last` days) is this rule's day.
    fn matches(self, day: u32, weekday: u32, last: u32) -> bool {
        match self {
            DayRule::BeforeLast(n) => last.checked_sub(n) == Some(day),
            DayRule::NearestWeekday(n) => n <= last && nearest_weekday(n, (weekday + 7 * 5 + n - day) % 7, last) == day,
            DayRule::LastWeekday => {
                let last_weekday = (weekday + 7 * 5 + last - day) % 7;
                let back = match last_weekday {
                    0 => 2, // Sunday: the Friday before
                    6 => 1, // Saturday: the Friday before
                    _ => 0,
                };
                day == last - back
            }
        }
    }
}

/// The weekday nearest day `n` (itself a `weekday_of_n`), staying in a month
/// of `last` days: a Saturday moves to the Friday before, a Sunday to the
/// Monday after — unless that leaves the month, then the other way.
fn nearest_weekday(n: u32, weekday_of_n: u32, last: u32) -> u32 {
    match weekday_of_n {
        6 if n == 1 => 3,
        6 => n - 1,
        0 if n == last => n - 2,
        0 => n + 1,
        _ => n,
    }
}

impl WeekdayRule {
    fn matches(self, day: u32, weekday: u32, last: u32) -> bool {
        match self {
            WeekdayRule::Last(d) => weekday == d && day + 7 > last,
            WeekdayRule::Nth(d, n) => weekday == d && (day - 1) / 7 + 1 == n,
        }
    }
}

/// Days in `month` of `year`.
fn days_in_month(year: i64, month: u32) -> u32 {
    let (next_year, next_month) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
    u32::try_from(days_from_civil(next_year, next_month, 1) - days_from_civil(year, month, 1)).unwrap_or(31)
}

/// Split the day-of-month field into its `L`/`W` items and the rest (the
/// ordinary items, joined back; `None` if there were none).
fn day_rules(text: &str) -> Result<(Vec<DayRule>, Option<String>), String> {
    let mut rules = Vec::new();
    let mut plain = Vec::new();
    for item in text.split(',') {
        let upper = item.to_ascii_uppercase();
        if upper == "L" {
            rules.push(DayRule::BeforeLast(0));
        } else if upper == "LW" || upper == "WL" {
            rules.push(DayRule::LastWeekday);
        } else if let Some(n) = upper.strip_prefix("L-") {
            let n: u32 = n.parse().ok().filter(|n| *n < 31).ok_or_else(|| format!("bad offset in {item:?} (L-1 to L-30)"))?;
            rules.push(DayRule::BeforeLast(n));
        } else if let Some(n) = upper.strip_suffix('W') {
            let n: u32 = n.parse().ok().filter(|n| (1..=31).contains(n)).ok_or_else(|| format!("bad day in {item:?} (1W to 31W)"))?;
            rules.push(DayRule::NearestWeekday(n));
        } else {
            plain.push(item);
        }
    }
    Ok((rules, (!plain.is_empty()).then(|| plain.join(","))))
}

/// Split the day-of-week field into its `L`/`#` items and the rest.
fn weekday_rules(text: &str) -> Result<(Vec<WeekdayRule>, Option<String>), String> {
    let day = |s: &str, item: &str| -> Result<u32, String> {
        let d = match WEEKDAYS.iter().position(|n| n.eq_ignore_ascii_case(s)) {
            Some(i) => i as u32,
            None => s.parse().ok().filter(|d| *d <= 7).ok_or_else(|| format!("bad weekday in {item:?}"))?,
        };
        Ok(d % 7)
    };
    let mut rules = Vec::new();
    let mut plain = Vec::new();
    for item in text.split(',') {
        if let Some((d, n)) = item.split_once('#') {
            let n: u32 = n.parse().ok().filter(|n| (1..=5).contains(n)).ok_or_else(|| format!("bad count in {item:?} (#1 to #5)"))?;
            rules.push(WeekdayRule::Nth(day(d, item)?, n));
        } else if item.len() > 1 && (item.ends_with('L') || item.ends_with('l')) {
            rules.push(WeekdayRule::Last(day(&item[..item.len() - 1], item)?));
        } else if item.eq_ignore_ascii_case("L") {
            return Err("L alone is ambiguous here: name the weekday, as in 5L (last Friday)".into());
        } else {
            plain.push(item);
        }
    }
    Ok((rules, (!plain.is_empty()).then(|| plain.join(","))))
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
            let (year, month, dom) = civil_from_days(day);
            let weekday = (day + 4).rem_euclid(7) as u32;
            if !self.cron.day_matches(year, month, dom, weekday) {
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
    fn last_day_nearest_weekday_and_nth_weekday() {
        let t = utc_instant(2026, 12, 1, 12, 0, 0); // a Tuesday
        // Last day of the month, and three days before it.
        assert_eq!(next("0 18 L * *", Zone::Utc, t), Some(utc_instant(2026, 12, 31, 18, 0, 0)));
        assert_eq!(next("0 0 L 2 *", Zone::Utc, t), Some(utc_instant(2027, 2, 28, 0, 0, 0)));
        assert_eq!(next("0 0 L 2 *", Zone::Utc, utc_instant(2028, 1, 1, 0, 0, 0)), Some(utc_instant(2028, 2, 29, 0, 0, 0)), "leap year");
        assert_eq!(next("0 0 L-3 * *", Zone::Utc, t), Some(utc_instant(2026, 12, 28, 0, 0, 0)));
        // Nearest weekday: 2026-08-15 is a Saturday → Friday 14th; 2026-11-15 a Sunday → Monday 16th.
        assert_eq!(next("0 0 15W 8 *", Zone::Utc, t), Some(utc_instant(2027, 8, 16, 0, 0, 0)), "2027-08-15 is a Sunday");
        assert_eq!(next("0 0 15W 8 *", Zone::Utc, utc_instant(2026, 1, 1, 0, 0, 0)), Some(utc_instant(2026, 8, 14, 0, 0, 0)));
        // The 1st on a Saturday does not leave the month: Monday the 3rd (2027-05-01 is a Saturday).
        assert_eq!(next("0 0 1W 5 *", Zone::Utc, t), Some(utc_instant(2027, 5, 3, 0, 0, 0)));
        // The 31st on a Sunday: Friday the 29th (2027-01-31 is a Sunday).
        assert_eq!(next("0 0 31W 1 *", Zone::Utc, t), Some(utc_instant(2027, 1, 29, 0, 0, 0)));
        // Last weekday: 2027-01-31 is a Sunday → Friday 29th.
        assert_eq!(next("0 0 LW 1 *", Zone::Utc, t), Some(utc_instant(2027, 1, 29, 0, 0, 0)));
        assert_eq!(next("0 0 LW * *", Zone::Utc, t), Some(utc_instant(2026, 12, 31, 0, 0, 0)), "a Thursday");
        // Last Friday of December 2026: the 25th. Second Monday: the 14th.
        assert_eq!(next("0 0 * * 5L", Zone::Utc, t), Some(utc_instant(2026, 12, 25, 0, 0, 0)));
        assert_eq!(next("0 0 * * friL", Zone::Utc, t), Some(utc_instant(2026, 12, 25, 0, 0, 0)));
        assert_eq!(next("0 0 * * mon#2", Zone::Utc, t), Some(utc_instant(2026, 12, 14, 0, 0, 0)));
        assert_eq!(next("0 0 * * 7#1", Zone::Utc, t), Some(utc_instant(2026, 12, 6, 0, 0, 0)), "7 is Sunday");
        // A fifth Tuesday only in months that have one: December 2026 has the 29th.
        assert_eq!(next("0 0 * * 2#5", Zone::Utc, t), Some(utc_instant(2026, 12, 29, 0, 0, 0)));
        // Mixed with ordinary items: the 1st, the 15th or the last.
        assert_eq!(next("0 0 1,15,L * *", Zone::Utc, utc_instant(2026, 12, 16, 0, 0, 0)), Some(utc_instant(2026, 12, 31, 0, 0, 0)));
        for bad in ["0 0 L-31 * *", "0 0 0W * *", "0 0 32W * *", "0 0 * * L", "0 0 * * 1#6", "0 0 * * 8L", "0 0 * * xx#1"] {
            assert!(Cron::parse(bad).is_err(), "accepted {bad:?}");
        }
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
