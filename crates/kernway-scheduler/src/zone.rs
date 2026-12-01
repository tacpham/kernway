//! Time zones: UTC, a fixed offset, or an IANA zone read from the system's compiled
//! tz database (TZif, RFC 8536) — including the POSIX `TZ` rule in the file's footer
//! that covers instants past the last listed transition.

use std::fmt;
use std::sync::Arc;

/// A time zone: how many seconds local time is ahead of UTC at a given instant.
#[derive(Clone)]
pub enum Zone {
    /// UTC.
    Utc,
    /// A fixed offset from UTC, in seconds east (`+07:00` = 25 200).
    Fixed(i32),
    /// An IANA zone (`America/Phoenix`).
    Named(Arc<TzData>),
}

impl fmt::Debug for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Zone::Utc => f.write_str("UTC"),
            Zone::Fixed(s) => write!(f, "UTC{:+}s", s),
            Zone::Named(tz) => f.write_str(&tz.name),
        }
    }
}

impl Zone {
    /// A fixed offset, in seconds east of UTC.
    #[must_use]
    pub fn fixed(seconds_east: i32) -> Self {
        Zone::Fixed(seconds_east)
    }

    /// The IANA zone `name` (`"America/Phoenix"`), from `$TZDIR` or
    /// `/usr/share/zoneinfo`. Windows ships no tz database: set `TZDIR` to a tzdata
    /// copy there.
    pub fn named(name: &str) -> Result<Self, String> {
        if name.eq_ignore_ascii_case("utc") || name == "Etc/UTC" {
            return Ok(Zone::Utc);
        }
        if name.split('/').any(|part| part == ".." || part.is_empty()) {
            return Err(format!("invalid time zone name {name:?}"));
        }
        let dirs: Vec<String> = std::env::var("TZDIR").ok().into_iter().chain(["/usr/share/zoneinfo".to_string(), "/usr/lib/zoneinfo".to_string()]).collect();
        for dir in &dirs {
            let path = std::path::Path::new(dir).join(name);
            if let Ok(bytes) = std::fs::read(&path) {
                return TzData::parse(name, &bytes).map(|tz| Zone::Named(Arc::new(tz)));
            }
        }
        Err(format!("time zone {name:?} not found in {} (set TZDIR to a tz database)", dirs.join(", ")))
    }

    /// Local time's offset from UTC, in seconds east, at the Unix instant `utc`.
    #[must_use]
    pub fn offset_at(&self, utc: i64) -> i32 {
        match self {
            Zone::Utc => 0,
            Zone::Fixed(s) => *s,
            Zone::Named(tz) => tz.offset_at(utc),
        }
    }

    /// The Unix instant of the civil (wall-clock) time `civil` (seconds since
    /// 1970-01-01T00:00 local). A time that occurs twice (clocks fall back) gives the
    /// first; a time that does not exist (clocks spring forward) is moved forward by
    /// the gap.
    #[must_use]
    pub fn resolve(&self, civil: i64) -> i64 {
        // Transitions are months apart, so the offsets a day either side are the only
        // candidates.
        let before = self.offset_at(civil - 86_400);
        let after = self.offset_at(civil + 86_400);
        let mut valid: Vec<i64> = [before, after].iter().map(|&o| civil - i64::from(o)).filter(|&u| i64::from(self.offset_at(u)) == civil - u).collect();
        valid.sort_unstable();
        valid.first().copied().unwrap_or(civil - i64::from(before))
    }
}

/// A compiled IANA zone.
pub struct TzData {
    name: String,
    /// Transition instants (Unix seconds), ascending.
    transitions: Vec<i64>,
    /// For each transition, the offset in effect from it on.
    offsets: Vec<i32>,
    /// The offset before the first transition.
    initial: i32,
    /// The rule for instants after the last transition.
    footer: Option<Posix>,
}

impl TzData {
    /// Parse a TZif (version 2 or later) file.
    pub fn parse(name: &str, data: &[u8]) -> Result<Self, String> {
        let bad = |why: &str| format!("{name}: not a TZif v2+ file ({why})");
        if data.len() < 44 || &data[..4] != b"TZif" {
            return Err(bad("magic"));
        }
        if data[4] < b'2' {
            return Err(bad("version 1 has no 64-bit data"));
        }
        let counts = |at: usize| -> Option<[usize; 6]> {
            let h = data.get(at + 20..at + 44)?;
            let n = |i: usize| u32::from_be_bytes([h[i], h[i + 1], h[i + 2], h[i + 3]]) as usize;
            Some([n(0), n(4), n(8), n(12), n(16), n(20)])
        };
        // isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt
        let [isut, isstd, leap, time, typ, chars] = counts(0).ok_or_else(|| bad("header"))?;
        let v1 = time * 4 + time + typ * 6 + chars + leap * 8 + isstd + isut;
        let h2 = 44 + v1;
        if data.get(h2..h2 + 4) != Some(b"TZif") {
            return Err(bad("second header"));
        }
        let [isut, isstd, leap, time, typ, chars] = counts(h2).ok_or_else(|| bad("second header"))?;
        let mut at = h2 + 44;
        let take = |at: &mut usize, n: usize| -> Result<&[u8], String> {
            let s = data.get(*at..*at + n).ok_or_else(|| bad("truncated"))?;
            *at += n;
            Ok(s)
        };
        let times: Vec<i64> = take(&mut at, time * 8)?.chunks(8).map(|c| i64::from_be_bytes(c.try_into().unwrap_or([0; 8]))).collect();
        let idx: Vec<u8> = take(&mut at, time)?.to_vec();
        let types: Vec<(i32, bool)> = take(&mut at, typ * 6)?.chunks(6).map(|c| (i32::from_be_bytes([c[0], c[1], c[2], c[3]]), c[4] != 0)).collect();
        take(&mut at, chars + leap * 12 + isstd + isut)?;
        if types.is_empty() {
            return Err(bad("no time types"));
        }
        let offsets = idx.iter().map(|&i| types.get(i as usize).map(|t| t.0).ok_or_else(|| bad("type index"))).collect::<Result<Vec<_>, _>>()?;
        // RFC 8536 §3.2: before the first transition, the first time type applies.
        let initial = types[0].0;
        let footer = data.get(at..).and_then(|rest| {
            let s = std::str::from_utf8(rest).ok()?;
            let s = s.strip_prefix('\n')?;
            let tz = &s[..s.find('\n')?];
            (!tz.is_empty()).then(|| Posix::parse(tz))
        });
        let footer = match footer {
            Some(Ok(p)) => Some(p),
            Some(Err(e)) => return Err(format!("{name}: footer TZ string: {e}")),
            None => None,
        };
        Ok(Self { name: name.to_string(), transitions: times, offsets, initial, footer })
    }

    fn offset_at(&self, utc: i64) -> i32 {
        let i = self.transitions.partition_point(|&t| t <= utc);
        if i == self.transitions.len() {
            if let Some(rule) = &self.footer {
                return rule.offset_at(utc);
            }
        }
        if i == 0 {
            self.initial
        } else {
            self.offsets[i - 1]
        }
    }
}

/// A POSIX `TZ` rule: `EST5EDT,M3.2.0,M11.1.0`, `<+07>-7`, `AEST-10AEDT,M10.1.0,M4.1.0/3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Posix {
    /// Standard offset, seconds east.
    std: i32,
    /// Daylight offset and the rules for when it starts and ends.
    dst: Option<(i32, Rule, Rule)>,
}

/// When a daylight period starts or ends in a year: a day, then a local time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rule {
    day: Day,
    /// Seconds after local midnight (may be negative or past 24 h).
    time: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Day {
    /// `Mm.w.d`: day `d` (0 = Sunday) of week `w` (5 = last) of month `m`.
    Month { m: u32, w: u32, d: u32 },
    /// `Jn`: day 1..=365, February 29 never counted.
    Julian1(u32),
    /// `n`: day 0..=365, February 29 counted.
    Julian0(u32),
}

impl Posix {
    pub(crate) fn parse(s: &str) -> Result<Self, String> {
        let mut p = Parser { s: s.as_bytes(), i: 0 };
        p.name()?;
        let std = -p.offset()?;
        if p.done() {
            return Ok(Self { std, dst: None });
        }
        p.name()?;
        let dst_off = if p.peek().is_some_and(|c| c == b',') { std + 3600 } else { -p.offset()? };
        let (start, end) = if p.eat(b',') {
            let start = p.rule()?;
            if !p.eat(b',') {
                return Err("expected ',end'".into());
            }
            (start, p.rule()?)
        } else {
            // The POSIX default (as glibc applies it): US rules.
            (Rule { day: Day::Month { m: 3, w: 2, d: 0 }, time: 7200 }, Rule { day: Day::Month { m: 11, w: 1, d: 0 }, time: 7200 })
        };
        if !p.done() {
            return Err(format!("trailing text in {s:?}"));
        }
        Ok(Self { std, dst: Some((dst_off, start, end)) })
    }

    fn offset_at(&self, utc: i64) -> i32 {
        let Some((dst, start, end)) = self.dst else { return self.std };
        let (year, _, _) = civil_from_days((utc + i64::from(self.std)).div_euclid(86_400));
        // Start is given in standard local time, end in daylight local time.
        let in_dst = |y: i64| {
            let s = start.instant(y) - i64::from(self.std);
            let e = end.instant(y) - i64::from(dst);
            if s < e {
                s <= utc && utc < e
            } else {
                !(e <= utc && utc < s)
            }
        };
        if in_dst(year) {
            dst
        } else {
            self.std
        }
    }
}

impl Rule {
    /// The civil instant (local seconds since the epoch) this rule names in `year`.
    fn instant(&self, year: i64) -> i64 {
        let leap = is_leap(year);
        let jan1 = days_from_civil(year, 1, 1);
        let day = match self.day {
            Day::Julian1(n) => jan1 + i64::from(n) - 1 + i64::from(leap && n >= 60),
            Day::Julian0(n) => jan1 + i64::from(n),
            Day::Month { m, w, d } => {
                let first = days_from_civil(year, m, 1);
                let first_dow = (first + 4).rem_euclid(7); // 1970-01-01 was a Thursday
                let mut day = first + (i64::from(d) - first_dow).rem_euclid(7) + 7 * (i64::from(w) - 1);
                let next_month = if m == 12 { days_from_civil(year + 1, 1, 1) } else { days_from_civil(year, m + 1, 1) };
                while day >= next_month {
                    day -= 7;
                }
                day
            }
        };
        day * 86_400 + i64::from(self.time)
    }
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }
    fn done(&self) -> bool {
        self.i >= self.s.len()
    }
    fn eat(&mut self, c: u8) -> bool {
        if self.peek() == Some(c) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    fn name(&mut self) -> Result<(), String> {
        if self.eat(b'<') {
            while self.peek().is_some_and(|c| c != b'>') {
                self.i += 1;
            }
            return if self.eat(b'>') { Ok(()) } else { Err("unterminated <name>".into()) };
        }
        let start = self.i;
        while self.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
            self.i += 1;
        }
        if self.i - start < 3 {
            return Err("zone abbreviation shorter than 3 letters".into());
        }
        Ok(())
    }
    fn number(&mut self) -> Result<i32, String> {
        let start = self.i;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.i += 1;
        }
        std::str::from_utf8(&self.s[start..self.i]).ok().and_then(|n| n.parse().ok()).ok_or_else(|| "expected a number".to_string())
    }
    /// `[+-]hh[:mm[:ss]]` in seconds (POSIX sign: positive is west of UTC).
    fn offset(&mut self) -> Result<i32, String> {
        let sign = if self.eat(b'-') {
            -1
        } else {
            self.eat(b'+');
            1
        };
        let mut secs = self.number()? * 3600;
        if self.eat(b':') {
            secs += self.number()? * 60;
            if self.eat(b':') {
                secs += self.number()?;
            }
        }
        Ok(sign * secs)
    }
    fn rule(&mut self) -> Result<Rule, String> {
        let day = if self.eat(b'M') {
            let m = self.number()? as u32;
            if !self.eat(b'.') {
                return Err("expected Mm.w.d".into());
            }
            let w = self.number()? as u32;
            if !self.eat(b'.') {
                return Err("expected Mm.w.d".into());
            }
            let d = self.number()? as u32;
            if !(1..=12).contains(&m) || !(1..=5).contains(&w) || d > 6 {
                return Err("Mm.w.d out of range".into());
            }
            Day::Month { m, w, d }
        } else if self.eat(b'J') {
            Day::Julian1(self.number()? as u32)
        } else {
            Day::Julian0(self.number()? as u32)
        };
        let time = if self.eat(b'/') { self.offset()? } else { 7200 };
        Ok(Rule { day, time })
    }
}

/// Days since 1970-01-01 of the proleptic Gregorian date `y-m-d` (Hinnant).
#[must_use]
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The date of `days` since 1970-01-01 (Hinnant).
#[must_use]
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub(crate) fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(y: i64, mo: u32, d: u32, h: i64, mi: i64) -> i64 {
        days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60
    }

    #[test]
    fn civil_round_trips() {
        for days in [-1_000_000, -1, 0, 1, 10_957, 20_000, 2_932_896] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(days_from_civil(2024, 2, 29)), (2024, 2, 29));
    }

    #[test]
    fn posix_us_eastern_rules() {
        let p = Posix::parse("EST5EDT,M3.2.0,M11.1.0").unwrap();
        // 2026: DST from Sun Mar 8 02:00 EST (07:00Z) to Sun Nov 1 02:00 EDT (06:00Z).
        assert_eq!(p.offset_at(utc(2026, 3, 8, 6, 59)), -5 * 3600);
        assert_eq!(p.offset_at(utc(2026, 3, 8, 7, 0)), -4 * 3600);
        assert_eq!(p.offset_at(utc(2026, 11, 1, 5, 59)), -4 * 3600);
        assert_eq!(p.offset_at(utc(2026, 11, 1, 6, 0)), -5 * 3600);
        // Far past any table: still right (2099 DST starts Mar 8).
        assert_eq!(p.offset_at(utc(2099, 7, 1, 12, 0)), -4 * 3600);
    }

    #[test]
    fn posix_southern_and_fixed_forms() {
        let syd = Posix::parse("AEST-10AEDT,M10.1.0,M4.1.0/3").unwrap();
        assert_eq!(syd.offset_at(utc(2026, 1, 15, 0, 0)), 11 * 3600, "January is summer");
        assert_eq!(syd.offset_at(utc(2026, 7, 15, 0, 0)), 10 * 3600);
        assert_eq!(Posix::parse("<+07>-7").unwrap().offset_at(0), 7 * 3600);
        assert_eq!(Posix::parse("MST7").unwrap().offset_at(0), -7 * 3600);
        assert!(Posix::parse("X5").is_err());
        assert!(Posix::parse("EST5EDT,M13.1.0,M11.1.0").is_err());
    }

    #[test]
    fn resolve_handles_gaps_and_repeats() {
        let z = Zone::Named(Arc::new(TzData { name: "test".into(), transitions: vec![], offsets: vec![], initial: 0, footer: Some(Posix::parse("EST5EDT,M3.2.0,M11.1.0").unwrap()) }));
        let civil = |y: i64, mo: u32, d: u32, h: i64, mi: i64| days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60;
        // Ordinary time.
        assert_eq!(z.resolve(civil(2026, 6, 1, 9, 0)), utc(2026, 6, 1, 13, 0));
        // 02:30 on spring-forward day does not exist: moved forward by the gap (03:30 EDT).
        assert_eq!(z.resolve(civil(2026, 3, 8, 2, 30)), utc(2026, 3, 8, 7, 30));
        // 01:30 on fall-back day happens twice: the first (EDT) one.
        assert_eq!(z.resolve(civil(2026, 11, 1, 1, 30)), utc(2026, 11, 1, 5, 30));
    }

    #[test]
    fn system_zones_load_when_present() {
        // The test machines (Linux/macOS CI) have a tz database; Windows runs this only
        // with TZDIR set.
        if std::path::Path::new("/usr/share/zoneinfo/America/New_York").exists() {
            let ny = Zone::named("America/New_York").unwrap();
            assert_eq!(ny.offset_at(utc(2026, 1, 15, 12, 0)), -5 * 3600);
            assert_eq!(ny.offset_at(utc(2026, 7, 15, 12, 0)), -4 * 3600);
            assert_eq!(ny.offset_at(utc(2060, 7, 15, 12, 0)), -4 * 3600, "past the table: footer rule");
            let phx = Zone::named("America/Phoenix").unwrap();
            assert_eq!(phx.offset_at(utc(2026, 7, 15, 12, 0)), -7 * 3600, "Arizona keeps standard time");
            let hcm = Zone::named("Asia/Ho_Chi_Minh").unwrap();
            assert_eq!(hcm.offset_at(utc(2026, 7, 15, 12, 0)), 7 * 3600);
        }
        assert!(Zone::named("Nowhere/Atlantis").is_err());
        assert!(Zone::named("../etc/passwd").is_err());
        assert!(matches!(Zone::named("UTC"), Ok(Zone::Utc)));
    }
}
