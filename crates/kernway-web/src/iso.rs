//! ISO 8601 dates on the wire, Unix-epoch seconds in storage.
//!
//! An entity keeps time as `i64` epoch seconds (cheap to compare and index, no
//! time-zone in the column); an API speaks ISO: `date` as `YYYY-MM-DD`,
//! `date-time` as an RFC 3339 instant in UTC, `2026-12-04T08:13:20Z` — what
//! kernway-ui's backend contract asks for. Put the conversion on the field:
//!
//! ```
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Booking {
//!     #[serde(with = "kernway_web::iso::date")]
//!     day: i64,                      // "2026-12-04"  <->  1_796_342_400
//!     #[serde(with = "kernway_web::iso::datetime")]
//!     starts_at: i64,                // "2026-12-04T03:00:00Z"
//!     #[serde(with = "kernway_web::iso::datetime_opt", default)]
//!     cancelled_at: Option<i64>,     // null when absent
//! }
//!
//! let b: Booking = serde_json::from_str(
//!     r#"{"day":"2026-12-04","starts_at":"2026-12-04T10:00:00+07:00","cancelled_at":null}"#,
//! ).unwrap();
//! assert_eq!(b.starts_at, 1_796_353_200);
//! assert_eq!(serde_json::to_value(&b).unwrap()["starts_at"], "2026-12-04T03:00:00Z");
//! ```
//!
//! Incoming instants may carry any offset (`+07:00`); they are stored as the
//! instant and always sent back in UTC (`Z`). A time without a zone is refused:
//! it names no instant. A `date` is stored as its midnight UTC; a business day in
//! a time zone is computed by the application from the shop's offset.

use std::fmt;

use kernway_core::time::{iso_date, iso_datetime, parse_iso_date, parse_iso_datetime};
use serde::de::{self, Visitor};
use serde::{Deserializer, Serializer};

struct Iso {
    what: &'static str,
    parse: fn(&str) -> Option<i64>,
}

impl Visitor<'_> for Iso {
    type Value = i64;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.what)
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<i64, E> {
        (self.parse)(v).ok_or_else(|| E::invalid_value(de::Unexpected::Str(v), &self))
    }
}

const DATE: &str = "an ISO 8601 date, YYYY-MM-DD";
const DATETIME: &str = "an RFC 3339 date-time with a zone, like 2026-12-04T08:13:20Z";

macro_rules! iso_module {
    ($name:ident, $opt:ident, $fmt:path, $parse:path, $what:expr, $doc:literal) => {
        #[doc = $doc]
        pub mod $name {
            use super::*;

            /// Epoch seconds → ISO text.
            pub fn serialize<S: Serializer>(v: &i64, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(&$fmt(*v))
            }

            /// ISO text → epoch seconds.
            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
                d.deserialize_str(Iso { what: $what, parse: $parse })
            }
        }

        #[doc = concat!("[`", stringify!($name), "`] for an `Option<i64>`: `None` is `null`. Add `#[serde(default)]` to accept a missing field.")]
        pub mod $opt {
            use super::*;

            /// `None` → `null`, else ISO text.
            #[allow(clippy::ref_option)] // serde's `with` hands the field by reference
            pub fn serialize<S: Serializer>(v: &Option<i64>, s: S) -> Result<S::Ok, S::Error> {
                match v {
                    Some(v) => s.serialize_str(&$fmt(*v)),
                    None => s.serialize_none(),
                }
            }

            /// `null` → `None`, else ISO text.
            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
                struct Opt;
                impl<'de> Visitor<'de> for Opt {
                    type Value = Option<i64>;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        write!(f, "null or {}", $what)
                    }
                    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                        Ok(None)
                    }
                    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                        Ok(None)
                    }
                    fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
                        d.deserialize_str(Iso { what: $what, parse: $parse }).map(Some)
                    }
                }
                d.deserialize_option(Opt)
            }
        }
    };
}

iso_module!(date, date_opt, iso_date, parse_iso_date, DATE, "`i64` epoch seconds (midnight UTC) ↔ `\"YYYY-MM-DD\"`.");
iso_module!(datetime, datetime_opt, iso_datetime, parse_iso_datetime, DATETIME, "`i64` epoch seconds ↔ `\"YYYY-MM-DDTHH:MM:SSZ\"` (any offset accepted in).");

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Row {
        #[serde(with = "super::date")]
        day: i64,
        #[serde(with = "super::datetime")]
        at: i64,
        #[serde(with = "super::datetime_opt", default)]
        done: Option<i64>,
        #[serde(with = "super::date_opt", default)]
        due: Option<i64>,
    }

    #[test]
    fn fields_go_out_as_iso_and_come_back() {
        let row = Row { day: 1_796_342_400, at: 1_796_353_200, done: None, due: Some(0) };
        let v = serde_json::to_value(&row).unwrap();
        assert_eq!(v, json!({ "day": "2026-12-04", "at": "2026-12-04T03:00:00Z", "done": null, "due": "1970-01-01" }));
        assert_eq!(serde_json::from_value::<Row>(v).unwrap(), row);
        let missing: Row = serde_json::from_value(json!({ "day": "2026-12-04", "at": "2026-12-04T10:00:00+07:00" })).unwrap();
        assert_eq!((missing.at, missing.done, missing.due), (1_796_353_200, None, None));
    }

    #[test]
    fn bad_values_are_refused_saying_what_was_expected() {
        let err = |v: serde_json::Value| serde_json::from_value::<Row>(v).unwrap_err().to_string();
        let e = err(json!({ "day": "2026-02-30", "at": "2026-12-04T07:00:00Z" }));
        assert!(e.contains("YYYY-MM-DD"), "{e}");
        let e = err(json!({ "day": "2026-12-04", "at": "2026-12-04T07:00:00" }));
        assert!(e.contains("with a zone"), "{e}");
        let e = err(json!({ "day": "2026-12-04", "at": 1_796_353_200 }));
        assert!(e.contains("RFC 3339"), "{e}");
    }
}
