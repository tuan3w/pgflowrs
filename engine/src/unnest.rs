//! The typed columnar encoder of an `executemany` INSERT run through `unnest`.
//!
//! The caller sends the rows as one JSON array of columns. This module reads that
//! text once, with the target column types known (the cached `unnest` statement),
//! and writes every column straight into the binary form of the array parameter
//! the statement binds: no `serde_json::Value`, no `Pg` value, no per-cell
//! allocation. A value that is not in the form the column type wants (a float for
//! an integer column, a string that is no timestamp, ...) makes the whole attempt
//! return `None`: the caller then runs the general conversion, which decides and
//! reports exactly as it always did.

use std::fmt;

use bytes::{BufMut, BytesMut};
use postgres_types::{ToSql, Type};
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, SeqAccess, Visitor};

use crate::sql;

/// How one column's JSON values become array elements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColKind {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Text,
    Bool,
    Timestamp,
    Timestamptz,
    Date,
    Time,
    Uuid,
    Jsonb,
    Json,
    /// An enum placeholder bound as `text[]` (the statement casts it back):
    /// strings only.
    Carrier,
    /// An array placeholder bound as `text[]` of array literals (the statement
    /// casts it back): a JSON array becomes its literal, a string is one already.
    CarrierArray,
}

/// The kind of a column whose `unnest` array has `member` elements, `None` for a
/// type this encoder does not write.
pub fn native_kind(member: &Type) -> Option<ColKind> {
    Some(match *member {
        Type::INT2 => ColKind::Int2,
        Type::INT4 => ColKind::Int4,
        Type::INT8 => ColKind::Int8,
        Type::FLOAT4 => ColKind::Float4,
        Type::FLOAT8 => ColKind::Float8,
        Type::NUMERIC => ColKind::Numeric,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => ColKind::Text,
        Type::BOOL => ColKind::Bool,
        Type::TIMESTAMP => ColKind::Timestamp,
        Type::TIMESTAMPTZ => ColKind::Timestamptz,
        Type::DATE => ColKind::Date,
        Type::TIME => ColKind::Time,
        Type::UUID => ColKind::Uuid,
        Type::JSONB => ColKind::Jsonb,
        Type::JSON => ColKind::Json,
        _ => return None,
    })
}

/// Number of elements of the first column of `json` (`[[a,b,..],[..]]`), counted
/// without parsing the values; `None` when the text does not start like that.
pub fn first_column_len(json: &str) -> Option<usize> {
    let b = json.as_bytes();
    let mut i = 0;
    while i < b.len() && b[i].is_ascii_whitespace() {
        i += 1;
    }
    if b.get(i) != Some(&b'[') {
        return None;
    }
    i += 1;
    while i < b.len() && b[i].is_ascii_whitespace() {
        i += 1;
    }
    if b.get(i) != Some(&b'[') {
        return None;
    }
    i += 1;
    let (mut depth, mut count, mut any, mut in_str) = (0usize, 0usize, false, false);
    while i < b.len() {
        let c = b[i];
        if in_str {
            match c {
                b'\\' => i += 1,
                b'"' => in_str = false,
                _ => {}
            }
        } else {
            match c {
                b'"' => {
                    in_str = true;
                    any = true;
                }
                b'[' | b'{' => {
                    depth += 1;
                    any = true;
                }
                b']' | b'}' => {
                    if depth == 0 {
                        return Some(if any { count + 1 } else { 0 });
                    }
                    depth -= 1;
                }
                b',' if depth == 0 => count += 1,
                c if c.is_ascii_whitespace() => {}
                _ => any = true,
            }
        }
        i += 1;
    }
    None
}

/// Parse `json` (an array with one array of values per column) into the array
/// parameters of the columns `kinds` (with element type oids `oids`); every column
/// must hold the same number of values (`rows_hint` of them, for sizing). `None` for
/// anything else.
pub fn encode(json: &str, kinds: &[ColKind], oids: &[u32], rows_hint: usize) -> Option<Vec<BytesMut>> {
    let mut out = Vec::with_capacity(kinds.len());
    let mut rows = None;
    let mut de = serde_json::Deserializer::from_str(json);
    de.deserialize_seq(Top {
        kinds,
        oids,
        hint: rows_hint,
        out: &mut out,
        rows: &mut rows,
    })
    .ok()?;
    de.end().ok()?;
    rows.map(|_| out)
}

struct Top<'a> {
    kinds: &'a [ColKind],
    oids: &'a [u32],
    hint: usize,
    out: &'a mut Vec<BytesMut>,
    rows: &'a mut Option<usize>,
}

impl<'de> Visitor<'de> for Top<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array of columns")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        for (&kind, &oid) in self.kinds.iter().zip(self.oids) {
            let mut buf = BytesMut::with_capacity(20 + self.hint * element_hint(kind));
            buf.put_i32(1); // one dimension
            buf.put_i32(0); // flags: the server finds the nulls by their length
            buf.put_u32(oid);
            buf.put_i32(0); // the length, once known
            buf.put_i32(1); // lower bound
            let n = seq
                .next_element_seed(Column {
                    kind,
                    buf: &mut buf,
                })?
                .ok_or_else(|| de::Error::custom("fewer columns"))?;
            let rows_in_column = i32::try_from(n).map_err(|_| de::Error::custom("too many rows"))?;
            buf[12..16].copy_from_slice(&rows_in_column.to_be_bytes());
            match *self.rows {
                None => *self.rows = Some(n),
                Some(r) if r == n => {}
                Some(_) => return Err(de::Error::custom("rows differ in length")),
            }
            self.out.push(buf);
        }
        if seq.next_element::<IgnoredAny>()?.is_some() {
            return Err(de::Error::custom("more columns"));
        }
        Ok(())
    }
}

fn element_hint(kind: ColKind) -> usize {
    match kind {
        ColKind::Int2 => 6,
        ColKind::Int4 | ColKind::Float4 => 8,
        ColKind::Int8 | ColKind::Float8 | ColKind::Timestamp | ColKind::Timestamptz => 12,
        ColKind::Bool => 5,
        ColKind::Uuid => 20,
        ColKind::Numeric | ColKind::Date | ColKind::Time => 16,
        _ => 24,
    }
}

struct Column<'a> {
    kind: ColKind,
    buf: &'a mut BytesMut,
}

impl<'de> DeserializeSeed<'de> for Column<'_> {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<usize, D::Error> {
        d.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Column<'_> {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array of values")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<usize, A::Error> {
        let mut n = 0;
        while seq
            .next_element_seed(Cell {
                kind: self.kind,
                buf: &mut *self.buf,
            })?
            .is_some()
        {
            n += 1;
        }
        Ok(n)
    }
}

struct Cell<'a> {
    kind: ColKind,
    buf: &'a mut BytesMut,
}

impl<'de> DeserializeSeed<'de> for Cell<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

fn decline<E: de::Error>() -> E {
    E::custom("not in the form of the column")
}

/// Write an element whose bytes `f` produces after its length prefix; false
/// leaves nothing written.
fn element(buf: &mut BytesMut, f: impl FnOnce(&mut BytesMut) -> bool) -> bool {
    let at = buf.len();
    buf.put_i32(0);
    if !f(buf) {
        buf.truncate(at);
        return false;
    }
    let Ok(n) = i32::try_from(buf.len() - at - 4) else {
        buf.truncate(at);
        return false;
    };
    buf[at..at + 4].copy_from_slice(&n.to_be_bytes());
    true
}

/// An element of raw text bytes, false (nothing written) when its length does not fit
/// the wire's 32-bit field.
fn put_text(buf: &mut BytesMut, s: &str) -> bool {
    let Ok(n) = i32::try_from(s.len()) else {
        return false;
    };
    buf.put_i32(n);
    buf.put_slice(s.as_bytes());
    true
}

impl Cell<'_> {
    fn integer<E: de::Error>(self, v: i64) -> Result<(), E> {
        let buf = self.buf;
        match self.kind {
            ColKind::Int2 => {
                let v = i16::try_from(v).map_err(|_| decline::<E>())?;
                buf.put_i32(2);
                buf.put_i16(v);
            }
            ColKind::Int4 => {
                let v = i32::try_from(v).map_err(|_| decline::<E>())?;
                buf.put_i32(4);
                buf.put_i32(v);
            }
            ColKind::Int8 => {
                buf.put_i32(8);
                buf.put_i64(v);
            }
            ColKind::Float4 => {
                buf.put_i32(4);
                buf.put_f32(v as f32);
            }
            ColKind::Float8 => {
                buf.put_i32(8);
                buf.put_f64(v as f64);
            }
            ColKind::Numeric => {
                if !element(buf, |b| sql::numeric_i64_to_sql(v, b).is_ok()) {
                    return Err(decline());
                }
            }
            _ => return Err(decline()),
        }
        Ok(())
    }
}

impl<'de> Visitor<'de> for Cell<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.buf.put_i32(-1);
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        if self.kind != ColKind::Bool {
            return Err(decline());
        }
        self.buf.put_i32(1);
        self.buf.put_u8(v as u8);
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.integer(v)
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        match i64::try_from(v) {
            Ok(v) => self.integer(v),
            // a NUMERIC keeps every digit; through f64 18446744073709551615 would come
            // out as 18446744073709552000
            Err(_) if self.kind == ColKind::Numeric => {
                if !element(self.buf, |b| {
                    sql::numeric_u64_groups(false, v, b);
                    true
                }) {
                    return Err(decline());
                }
                Ok(())
            }
            Err(_) => self.real(v as f64),
        }
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        self.real(v)
    }

    fn visit_str<E: de::Error>(self, s: &str) -> Result<(), E> {
        let buf = self.buf;
        match self.kind {
            ColKind::Text | ColKind::Carrier | ColKind::CarrierArray => {
                if !put_text(buf, s) {
                    return Err(decline());
                }
            }
            ColKind::Numeric => {
                if !element(buf, |b| sql::numeric_text_to_sql(s, b).is_ok()) {
                    return Err(decline());
                }
            }
            ColKind::Uuid => {
                let u = uuid::Uuid::parse_str(s).map_err(|_| decline::<E>())?;
                buf.put_i32(16);
                buf.put_slice(u.as_bytes());
            }
            ColKind::Jsonb => {
                let Ok(n) = i32::try_from(s.len() + 1) else {
                    return Err(decline());
                };
                buf.put_i32(n);
                buf.put_u8(1);
                buf.put_slice(s.as_bytes());
            }
            ColKind::Json => {
                if !put_text(buf, s) {
                    return Err(decline());
                }
            }
            ColKind::Timestamptz => {
                let t = timestamptz(s).ok_or_else(decline::<E>)?;
                // the stored value is the UTC moment: one the offset pushes out of the
                // years `time` represents (9999-12-31T23:00-05:00) is not encodable
                let Some(utc) = sql::utc_moment(t) else {
                    return Err(decline());
                };
                if !element(buf, |b| utc.to_sql(&Type::TIMESTAMP, b).is_ok()) {
                    return Err(decline());
                }
            }
            ColKind::Timestamp => {
                let t = timestamp(s).ok_or_else(decline::<E>)?;
                if !element(buf, |b| t.to_sql(&Type::TIMESTAMP, b).is_ok()) {
                    return Err(decline());
                }
            }
            ColKind::Date => {
                let d = date(s).ok_or_else(decline::<E>)?;
                if !element(buf, |b| d.to_sql(&Type::DATE, b).is_ok()) {
                    return Err(decline());
                }
            }
            ColKind::Time => {
                let t = time_of_day(s).ok_or_else(decline::<E>)?;
                if !element(buf, |b| t.to_sql(&Type::TIME, b).is_ok()) {
                    return Err(decline());
                }
            }
            _ => return Err(decline()),
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        if self.kind != ColKind::CarrierArray {
            return Err(decline());
        }
        let buf = self.buf;
        let at = buf.len();
        buf.put_i32(0);
        Literal(&mut *buf).visit_seq(seq)?;
        let Ok(n) = i32::try_from(buf.len() - at - 4) else {
            return Err(decline());
        };
        buf[at..at + 4].copy_from_slice(&n.to_be_bytes());
        Ok(())
    }
}

/// A JSON array written as the PostgreSQL array literal `{a,b,...}`, as
/// `sql::array_text_literal` renders it, without building a `Value` first.
struct Literal<'a>(&'a mut BytesMut);

impl<'de> Visitor<'de> for Literal<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        self.0.put_u8(b'{');
        let mut first = true;
        while seq
            .next_element_seed(Item {
                out: &mut *self.0,
                comma: !first,
            })?
            .is_some()
        {
            first = false;
        }
        self.0.put_u8(b'}');
        Ok(())
    }
}

/// One element of an array literal (preceded by a comma when `comma`).
struct Item<'a> {
    out: &'a mut BytesMut,
    comma: bool,
}

impl<'de> DeserializeSeed<'de> for Item<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        if self.comma {
            self.out.put_u8(b',');
        }
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Item<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array element")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.out.put_slice(b"NULL");
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.out.put_u8(if v { b't' } else { b'f' });
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        use std::fmt::Write as _;
        write!(self.out, "{v}").map_err(|_| decline::<E>())
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        use std::fmt::Write as _;
        write!(self.out, "{v}").map_err(|_| decline::<E>())
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        use std::fmt::Write as _;
        let number = serde_json::Number::from_f64(v).ok_or_else(decline::<E>)?;
        write!(self.out, "{number}").map_err(|_| decline::<E>())
    }

    fn visit_str<E: de::Error>(self, s: &str) -> Result<(), E> {
        let out = self.out;
        let needs_quotes = s.is_empty()
            || s.eq_ignore_ascii_case("null")
            || s.contains(['{', '}', ',', '"', '\\', ' ', '\t', '\n', '\r', '\x0b', '\x0c']);
        if !needs_quotes {
            out.put_slice(s.as_bytes());
            return Ok(());
        }
        out.put_u8(b'"');
        let mut from = 0;
        for (i, c) in s.bytes().enumerate() {
            if c == b'"' || c == b'\\' {
                out.put_slice(&s.as_bytes()[from..i]);
                out.put_u8(b'\\');
                from = i;
            }
        }
        out.put_slice(&s.as_bytes()[from..]);
        out.put_u8(b'"');
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<(), A::Error> {
        Literal(self.out).visit_seq(seq)
    }
}

impl Cell<'_> {
    fn real<E: de::Error>(self, v: f64) -> Result<(), E> {
        let buf = self.buf;
        match self.kind {
            ColKind::Float4 => {
                let narrow = v as f32;
                if narrow.is_infinite() {
                    // out of the range of real: the general path reports it
                    return Err(decline());
                }
                buf.put_i32(4);
                buf.put_f32(narrow);
            }
            ColKind::Float8 => {
                buf.put_i32(8);
                buf.put_f64(v);
            }
            ColKind::Numeric => {
                if !element(buf, |b| sql::numeric_f64_to_sql(v, b).is_ok()) {
                    return Err(decline());
                }
            }
            _ => return Err(decline()),
        }
        Ok(())
    }
}

// -- time values: the strict forms by hand, everything else by the general parsers -------------

fn two(b: &[u8]) -> Option<u8> {
    if b[0].is_ascii_digit() && b[1].is_ascii_digit() {
        Some((b[0] - b'0') * 10 + (b[1] - b'0'))
    } else {
        None
    }
}

/// `YYYY-MM-DD`.
fn date_strict(b: &[u8]) -> Option<time::Date> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let year = i32::from(two(&b[0..2])?) * 100 + i32::from(two(&b[2..4])?);
    let month = time::Month::try_from(two(&b[5..7])?).ok()?;
    time::Date::from_calendar_date(year, month, two(&b[8..10])?).ok()
}

/// `HH:MM:SS[.f{1,6}]`, the whole of `b`.
fn clock_strict(b: &[u8]) -> Option<time::Time> {
    if b.len() < 8 || b[2] != b':' || b[5] != b':' {
        return None;
    }
    let micro = if b.len() == 8 {
        0
    } else {
        let frac = &b[9..];
        if b[8] != b'.' || frac.is_empty() || frac.len() > 6 || !frac.iter().all(u8::is_ascii_digit)
        {
            return None;
        }
        let mut v = frac.iter().fold(0u32, |a, &d| a * 10 + u32::from(d - b'0'));
        for _ in frac.len()..6 {
            v *= 10;
        }
        v
    };
    time::Time::from_hms_micro(two(&b[0..2])?, two(&b[3..5])?, two(&b[6..8])?, micro).ok()
}

fn date(s: &str) -> Option<time::Date> {
    date_strict(s.as_bytes()).or_else(|| {
        time::Date::parse(s, &time::format_description::well_known::Iso8601::DATE).ok()
    })
}

fn time_of_day(s: &str) -> Option<time::Time> {
    clock_strict(s.as_bytes()).or_else(|| {
        time::Time::parse(s, &time::format_description::well_known::Iso8601::TIME).ok()
    })
}

/// `YYYY-MM-DDTHH:MM:SS[.f{1,6}]` followed by nothing, `Z` or `+HH:MM`: the
/// moment, and the offset in seconds when the text has one.
fn datetime_strict(s: &str) -> Option<(time::PrimitiveDateTime, Option<i32>)> {
    let b = s.as_bytes();
    if b.len() < 19 || b[10] != b'T' {
        return None;
    }
    let mut end = 19;
    if b.get(19) == Some(&b'.') {
        end = 20;
        while end < b.len() && b[end].is_ascii_digit() {
            end += 1;
        }
    }
    let moment = time::PrimitiveDateTime::new(date_strict(&b[..10])?, clock_strict(&b[11..end])?);
    let rest = &b[end..];
    let offset = match rest {
        [] => None,
        [b'Z'] => Some(0),
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let (hours, minutes) = (two(&[*h1, *h2])?, two(&[*m1, *m2])?);
            // the ranges the general parser (`time::UtcOffset::from_hms`) accepts
            if hours > 25 || minutes > 59 {
                return None;
            }
            let seconds = i32::from(hours) * 3600 + i32::from(minutes) * 60;
            Some(if *sign == b'-' { -seconds } else { seconds })
        }
        _ => return None,
    };
    Some((moment, offset))
}

fn timestamptz(s: &str) -> Option<time::OffsetDateTime> {
    if let Some((moment, offset)) = datetime_strict(s) {
        let offset = time::UtcOffset::from_whole_seconds(offset.unwrap_or(0)).ok()?;
        return Some(moment.assume_offset(offset));
    }
    sql::parse_timestamptz(s)
}

fn timestamp(s: &str) -> Option<time::PrimitiveDateTime> {
    if let Some((moment, _)) = datetime_strict(s) {
        return Some(moment);
    }
    sql::parse_timestamp(s)
}


/// The reference the encoder is checked against, for the tests and the fuzz target: the
/// per-cell conversion `unnest_insert` runs when `encode` declines.
#[doc(hidden)]
pub mod oracle {
    use super::*;

    pub type Picks = Vec<(ColKind, Type)>;

    /// Every kind the engine writes natively, with the member type the statement declares.
    pub fn kinds() -> Vec<(ColKind, Type)> {
        vec![
            (ColKind::Int2, Type::INT2),
            (ColKind::Int4, Type::INT4),
            (ColKind::Int8, Type::INT8),
            (ColKind::Float4, Type::FLOAT4),
            (ColKind::Float8, Type::FLOAT8),
            (ColKind::Numeric, Type::NUMERIC),
            (ColKind::Text, Type::TEXT),
            (ColKind::Text, Type::VARCHAR),
            (ColKind::Bool, Type::BOOL),
            (ColKind::Timestamp, Type::TIMESTAMP),
            (ColKind::Timestamptz, Type::TIMESTAMPTZ),
            (ColKind::Date, Type::DATE),
            (ColKind::Time, Type::TIME),
            (ColKind::Uuid, Type::UUID),
            (ColKind::Jsonb, Type::JSONB),
            (ColKind::Json, Type::JSON),
        ]
    }


    /// What the per-cell conversion makes of the batch: the binary array of each column, or None
    /// when a value is not in the form its column takes (the caller then runs the general path).
    pub fn old_path(json: &str, picks: &[(ColKind, Type)]) -> Option<Vec<Vec<u8>>> {
        let columns: Vec<Vec<serde_json::Value>> = serde_json::from_str(json).ok()?;
        if columns.len() != picks.len() {
            return None;
        }
        let mut out = Vec::new();
        for (values, (_, member)) in columns.iter().zip(picks) {
            let array = crate::unnest_array_type(member)?;
            let mut column = Vec::with_capacity(values.len());
            for v in values {
                let pg = sql::json_to_pg_typed(v, Some(member)).value;
                if !crate::unnest_fits(&pg, member) {
                    return None;
                }
                column.push(pg);
            }
            let typed = sql::TypedPg { value: sql::Pg::Array(column), declared: Some(array.clone()) };
            let mut buf = BytesMut::new();
            typed.to_sql(&array, &mut buf).ok()?;
            out.push(buf.to_vec());
        }
        Some(out)
    }


    /// The binary array with its flags word cleared: the per-cell conversion sets the "has
    /// nulls" bit, the encoder leaves it 0 (the server finds the nulls by their length -1 and
    /// takes a flags word of 0 or 1 alike).
    pub fn without_flags(mut bytes: Vec<u8>) -> Vec<u8> {
        if bytes.len() >= 8 {
            bytes[4..8].fill(0);
        }
        bytes
    }

    /// The elements of a binary array of one dimension (None: a NULL), or None when the bytes
    /// are not one.
    fn elements(bytes: &[u8]) -> Option<Vec<Option<&[u8]>>> {
        let mut at = 20usize;
        let mut out = Vec::new();
        while at < bytes.len() {
            let len = i32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?);
            at += 4;
            if len < 0 {
                out.push(None);
            } else {
                let len = len as usize;
                out.push(Some(bytes.get(at..at + len)?));
                at += len;
            }
        }
        Some(out)
    }

    /// Whether the encoder's array and the per-cell conversion's mean the same: the same bytes
    /// (flags word aside); for jsonb the same JSON values, as the server stores them (the encoder
    /// passes the text on as it was sent, the conversion writes the parsed value's text).
    pub fn same(kind: ColKind, new: &[u8], old: &[u8]) -> bool {
        if kind != ColKind::Jsonb {
            return without_flags(new.to_vec()) == without_flags(old.to_vec());
        }
        let (Some(new), Some(old)) = (elements(new), elements(old)) else {
            return false;
        };
        new.len() == old.len()
            && new.iter().zip(&old).all(|pair| match pair {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.first() == Some(&1)
                        && b.first() == Some(&1)
                        && serde_json::from_slice::<serde_json::Value>(&a[1..]).ok()
                            == serde_json::from_slice::<serde_json::Value>(&b[1..]).ok()
                }
                _ => false,
            })
    }

    /// 6000 base-10000 digits at most per NUMERIC element, plus its header.
    pub const MAX_ELEMENT: usize = 4 + 8 + 2 * 3001;


    /// Encode `json` for the columns `picks` and check what comes out: no column is larger
    /// than its rows can be, and where the per-cell conversion accepts the batch the bytes are
    /// the same. `Err` says what is wrong; `Ok(true)` when the encoder took the batch.
    pub fn check(json: &str, picks: &[(ColKind, Type)]) -> Result<bool, String> {
        let ks: Vec<ColKind> = picks.iter().map(|p| p.0).collect();
        let oids: Vec<u32> = picks.iter().map(|p| p.1.oid()).collect();
        let hint = first_column_len(json).unwrap_or(0);
        let new = encode(json, &ks, &oids, hint);
        if let Some(bufs) = &new {
            for buf in bufs {
                if buf.len() > 20 + (json.len() + 1) * MAX_ELEMENT {
                    return Err(format!("{} bytes from {} bytes of input", buf.len(), json.len()));
                }
            }
        }
        if let Some(old) = old_path(json, picks) {
            if let Some(new) = &new {
                let same = new.iter().zip(&old).zip(picks).all(|((n, o), (kind, _))| same(*kind, n, o));
                if !same {
                    return Err(format!("the encoder and the per-cell conversion differ on {json}"));
                }
            }
        }
        Ok(new.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::oracle::{kinds, old_path, MAX_ELEMENT};
    use super::*;

    fn literal_of(json: &str) -> Option<String> {
        let mut out = BytesMut::new();
        let mut de = serde_json::Deserializer::from_str(json);
        de.deserialize_seq(Literal(&mut out)).ok()?;
        Some(String::from_utf8(out.to_vec()).unwrap())
    }

    #[test]
    fn array_literals_match_the_value_based_renderer() {
        for json in [
            r#"[]"#,
            r#"["x","y"]"#,
            r#"["a b","c,d","q\"x","back\\slash","","NULL","null","{}","é日","tab\t","nl\n"]"#,
            r#"[1,-2,3.5,1e100,100.0,18446744073709551615,0.1,true,false,null]"#,
            r#"[[1,2],[3,4]]"#,
            r#"[["a b",null],[]]"#,
        ] {
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            assert_eq!(
                literal_of(json).as_deref(),
                Some(sql::array_text_literal(&value).as_str()),
                "{json}"
            );
        }
        assert!(literal_of(r#"[{"a":1}]"#).is_none());
    }

    #[test]
    fn first_column_len_counts_without_parsing() {
        assert_eq!(first_column_len(r#"[[1,2,3],[4,5,6]]"#), Some(3));
        assert_eq!(first_column_len(r#"[["a,b","c]","d\""],[1,2,3]]"#), Some(3));
        assert_eq!(first_column_len(r#"[[[1,2],[3]],[1,2]]"#), Some(2));
        assert_eq!(first_column_len(r#"[[],[]]"#), Some(0));
        assert_eq!(first_column_len(r#"[]"#), None);
    }

    #[test]
    fn encode_writes_the_binary_array_of_each_column() {
        let out = encode(r#"[[1,null,3],["a","b",null]]"#, &[ColKind::Int4, ColKind::Text], &[23, 25], 3)
            .unwrap();
        // ndim 1, flags 0, element oid 23, 3 elements, lower bound 1, then 4+4, -1, 4+4 bytes
        let expect: Vec<u8> = [
            1i32.to_be_bytes().to_vec(),
            0i32.to_be_bytes().to_vec(),
            23u32.to_be_bytes().to_vec(),
            3i32.to_be_bytes().to_vec(),
            1i32.to_be_bytes().to_vec(),
            4i32.to_be_bytes().to_vec(),
            1i32.to_be_bytes().to_vec(),
            (-1i32).to_be_bytes().to_vec(),
            4i32.to_be_bytes().to_vec(),
            3i32.to_be_bytes().to_vec(),
        ]
        .concat();
        assert_eq!(&out[0][..], &expect[..]);
        assert_eq!(out.len(), 2);
        // a value not in the form of its column, ragged columns and extra columns decline
        assert!(encode(r#"[[1.5]]"#, &[ColKind::Int4], &[23], 1).is_none());
        assert!(encode(r#"[[1,2],[1]]"#, &[ColKind::Int4, ColKind::Int4], &[23, 23], 2).is_none());
        assert!(encode(r#"[[1],[2]]"#, &[ColKind::Int4], &[23], 1).is_none());
        assert!(encode(r#"[[1]]"#, &[ColKind::Int2, ColKind::Int2], &[21, 21], 1).is_none());
        assert!(encode(r#"[[40000]]"#, &[ColKind::Int2], &[21], 1).is_none());
    }

    #[test]
    fn timestamps_by_hand_equal_the_general_parsers() {
        for s in [
            "2024-01-02T03:04:05+00:00",
            "2024-01-02T03:04:05",
            "2024-01-02T03:04:05Z",
            "2024-01-02T03:04:05.123456+05:30",
            "2024-01-02T03:04:05.1-11:00",
            "0001-01-01T00:00:00+00:00",
            "9999-12-31T23:59:59.999999+00:00",
            "2024-01-02 03:04:05",
            "2024-01-02T03:04:05.1234567",
        ] {
            assert_eq!(timestamptz(s), sql::parse_timestamptz(s), "{s}");
            assert_eq!(timestamp(s), sql::parse_timestamp(s), "{s}");
        }
        assert!(timestamptz("2024-02-30T00:00:00").is_none());
        assert!(timestamptz("nonsense").is_none());
    }

    fn eight(cell: &str) -> String {
        format!("[[{}]]", vec![cell; 8].join(","))
    }

    /// A UTC moment past year 9999 panicked inside `OffsetDateTime::to_sql`: it declines now.
    #[test]
    fn a_timestamptz_past_year_9999_in_utc_declines_instead_of_panicking() {
        let json = eight(r#""9999-12-31T23:00:00-05:00""#);
        let out = std::panic::catch_unwind(|| encode(&json, &[ColKind::Timestamptz], &[1184], 8));
        assert!(matches!(out, Ok(None)), "{out:?}");
        assert!(sql::utc_moment(timestamptz("9999-12-31T23:00:00-05:00").unwrap()).is_none());
        assert!(encode(&eight(r#""9999-12-31T23:00:00+05:00""#), &[ColKind::Timestamptz], &[1184], 8).is_some());
    }

    #[test]
    fn numeric_text_that_is_no_number_declines() {
        for bad in ["12x4", "", "+", "-", ".", "1,234.50", "abc", "1 2", "1e", "e5", "1e1000000000", "1e2147483647", "1E+99999999999"] {
            let json = eight(&serde_json::to_string(bad).unwrap());
            assert!(encode(&json, &[ColKind::Numeric], &[1700], 8).is_none(), "{bad:?}");
        }
        assert!(encode(&eight(r#""12.50""#), &[ColKind::Numeric], &[1700], 8).is_some());
    }

    /// u64 past i64::MAX keeps every digit in a NUMERIC (it went through f64).
    #[test]
    fn a_u64_keeps_its_digits_in_a_numeric_column() {
        let out = encode(&eight("18446744073709551615"), &[ColKind::Numeric], &[1700], 8).unwrap();
        // element: length, ndigits 5, weight 4, base-10000 digits 1844 6744 0737 0955 1615
        let first = &out[0][20..];
        assert_eq!(i32::from_be_bytes(first[0..4].try_into().unwrap()), 8 + 10);
        assert_eq!(i16::from_be_bytes(first[4..6].try_into().unwrap()), 5);
        assert_eq!(i16::from_be_bytes(first[6..8].try_into().unwrap()), 4);
        let digits: Vec<u16> = (0..5).map(|i| u16::from_be_bytes(first[12 + 2 * i..14 + 2 * i].try_into().unwrap())).collect();
        assert_eq!(digits, [1844, 6744, 737, 955, 1615]);
    }

    #[test]
    fn a_real_out_of_range_and_bad_offsets_decline() {
        assert!(encode(&eight("1e39"), &[ColKind::Float4], &[700], 8).is_none());
        assert!(encode(&eight("3.4e38"), &[ColKind::Float4], &[700], 8).is_some());
        for s in ["2024-01-02T03:04:05+05:99", "2024-01-02T03:04:05+99:99", "2024-01-02T03:04:05-26:00"] {
            let json = eight(&serde_json::to_string(s).unwrap());
            assert!(encode(&json, &[ColKind::Timestamptz], &[1184], 8).is_none(), "{s}");
            assert!(encode(&json, &[ColKind::Timestamp], &[1114], 8).is_none(), "{s}");
        }
    }

    #[test]
    fn degenerate_batches_decline_and_send_nothing() {
        assert!(encode("[]", &[], &[], 0).is_none());
        assert!(encode("[[]]", &[ColKind::Int4], &[23], 0).is_some_and(|o| o[0].len() == 20)); // zero rows: header only
        assert!(encode("[[1,2],[1]]", &[ColKind::Int4, ColKind::Int4], &[23, 23], 2).is_none());
        assert!(encode(r#"[[1,"x"]]"#, &[ColKind::Int4], &[23], 2).is_none());
        // NaN / Infinity are not JSON; 65535+ cells in one column are fine for the encoder
        assert!(encode("[[NaN]]", &[ColKind::Float8], &[701], 1).is_none());
        let many = format!("[[{}]]", vec!["1"; 70_000].join(","));
        let out = encode(&many, &[ColKind::Int4], &[23], 70_000).unwrap();
        assert_eq!(i32::from_be_bytes(out[0][12..16].try_into().unwrap()), 70_000);
        assert_eq!(out[0].len(), 20 + 70_000 * 8);
    }

    // -- a deterministic randomized replay against the per-cell conversion -----------------------

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len() as u64) as usize]
        }
    }

    const STRINGS: &[&str] = &[
        "", "a", "plain text", "quo\"te", "back\\slash", "é日本語", "tab\t nl\n cr\r", "\u{1}\u{1f}", "\u{7f}", "emoji 😀",
        "NULL", "{}", "[1,2]", "\u{0}x", "12.50", "-0.001", "1e5", "1E-7", "007", "+5", ".5", "5.", "NaN", "Infinity",
        "12x4", "1e1000000000", "1e19999",
    ];

    fn string_literal(rng: &mut Rng) -> String {
        if rng.below(30) == 0 {
            return format!("\"{}\"", "9".repeat(40)); // a numeric text of forty digits
        }
        serde_json::to_string(*rng.pick(STRINGS)).unwrap()
    }

    fn timestamp_text(rng: &mut Rng) -> String {
        let year = *rng.pick(&[1, 1970, 1999, 2000, 2024, 9998, 9999]);
        let (m, d) = (1 + rng.below(12), 1 + rng.below(28));
        let (h, mi, sec) = (rng.below(24), rng.below(60), rng.below(60));
        let frac = *rng.pick(&["", ".1", ".123456", ".999999", ".1234567"]);
        let zone = *rng.pick(&["", "Z", "+00:00", "+05:30", "-11:00", "-05:00", "+05:99", "+14:00"]);
        let sep = *rng.pick(&["T", "T", "T", " "]);
        format!("{year:04}-{m:02}-{d:02}{sep}{h:02}:{mi:02}:{sec:02}{frac}{zone}")
    }

    /// One JSON value for a column of `kind`: mostly what the column takes, now and then
    /// something it does not.
    fn value(rng: &mut Rng, kind: ColKind, member: &Type) -> String {
        if rng.below(12) == 0 {
            return "null".into();
        }
        if rng.below(15) == 0 {
            return rng
                .pick(&["true", "false", "1.5", "-1", r#""x""#, "[1]", r#"{"a":1}"#, "1e400", "18446744073709551615", "-9223372036854775809"])
                .to_string();
        }
        match kind {
            ColKind::Int2 => rng.pick(&["0", "1", "-1", "32767", "-32768", "32768", "-32769", "100000"]).to_string(),
            ColKind::Int4 => rng.pick(&["0", "7", "-7", "2147483647", "-2147483648", "2147483648", "-2147483649"]).to_string(),
            ColKind::Int8 => rng
                .pick(&["0", "7", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "-9223372036854775809", "18446744073709551615"])
                .to_string(),
            ColKind::Float4 | ColKind::Float8 => rng
                .pick(&["0", "-0.0", "1", "1.5", "-2.25e-3", "3.4e38", "1e39", "1e-46", "1e308", "1.7976931348623157e308", "5e-324", "123456789012345678"])
                .to_string(),
            ColKind::Numeric => match rng.below(3) {
                0 => rng.pick(&["0", "1", "-1", "12345678901234567890", "0.1", "-0.000001", "1e5", "2.5e-7", "100.0", "18446744073709551615"]).to_string(),
                1 => string_literal(rng),
                _ => format!("{}.{}", rng.below(1_000_000) as i64 - 500_000, rng.below(100_000)),
            },
            ColKind::Text => string_literal(rng),
            ColKind::Bool => (if rng.below(2) == 0 { "true" } else { "false" }).into(),
            ColKind::Timestamp | ColKind::Timestamptz => format!("\"{}\"", timestamp_text(rng)),
            ColKind::Date => format!("\"{:04}-{:02}-{:02}\"", rng.pick(&[1, 1970, 2024, 9999]), 1 + rng.below(12), 1 + rng.below(30)),
            ColKind::Time => format!(
                "\"{:02}:{:02}:{:02}{}\"",
                rng.below(25),
                rng.below(61),
                rng.below(61),
                rng.pick(&["", ".5", ".123456"])
            ),
            ColKind::Uuid => rng
                .pick(&[
                    r#""123e4567-e89b-12d3-a456-426614174000""#,
                    r#""123E4567E89B12D3A456426614174000""#,
                    r#""not-a-uuid""#,
                    r#""{123e4567-e89b-12d3-a456-426614174000}""#,
                ])
                .to_string(),
            ColKind::Jsonb | ColKind::Json => rng
                .pick(&[
                    r#""{\"a\":1,\"b\":[1,2,{\"c\":null}]}""#,
                    r#""[]""#,
                    r#""1""#,
                    r#""\"s\"""#,
                    r#""true""#,
                    r#""null""#,
                    r#""{\"é\":\"é\"}""#,
                    r#""1e400""#,
                    r#""1.0""#,
                    r#""not json""#,
                    r#"{"a":1}"#,
                    "[1,2]",
                ])
                .to_string(),
            ColKind::Carrier | ColKind::CarrierArray => {
                let _ = member;
                string_literal(rng)
            }
        }
    }

    /// A batch: `columns` columns of `rows` values, as the JSON the driver sends.
    fn batch(rng: &mut Rng, picks: &[(ColKind, Type)], rows: usize) -> String {
        let columns: Vec<String> = picks
            .iter()
            .map(|(kind, member)| {
                let cells: Vec<String> = (0..rows).map(|_| value(rng, *kind, member)).collect();
                format!("[{}]", cells.join(","))
            })
            .collect();
        format!("[{}]", columns.join(","))
    }

    #[test]
    fn random_batches_of_every_column_type_equal_the_per_cell_conversion() {
        let kinds = kinds();
        let (mut accepted, mut equal, mut declined_where_old_accepts, mut batches) = (0usize, 0usize, 0usize, 0usize);
        for seed in 1..=3000u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            // one column type per batch half the time (every type is exercised alone), else a mix
            let width = if seed % 2 == 0 { 1 } else { 1 + rng.below(6) as usize };
            let picks: Vec<(ColKind, Type)> = if width == 1 {
                vec![kinds[(seed as usize / 2) % kinds.len()].clone()]
            } else {
                (0..width).map(|_| rng.pick(&kinds).clone()).collect()
            };
            let rows = *rng.pick(&[0usize, 1, 2, 8, 9, 31, 100]);
            let json = batch(&mut rng, &picks, rows);
            let ks: Vec<ColKind> = picks.iter().map(|p| p.0).collect();
            let oids: Vec<u32> = picks.iter().map(|p| p.1.oid()).collect();
            let hint = crate::unnest::first_column_len(&json).unwrap_or(0);
            let new = std::panic::catch_unwind(|| encode(&json, &ks, &oids, hint))
                .unwrap_or_else(|_| panic!("encode panicked on {json}"));
            let old = old_path(&json, &picks);
            batches += 1;
            if let Some(bufs) = &new {
                // bounded: no column is bigger than its rows can be
                for buf in bufs {
                    assert!(buf.len() <= 20 + rows * MAX_ELEMENT, "{} bytes for {rows} rows: {json}", buf.len());
                }
            }
            if let Some(old) = old {
                accepted += 1;
                match new {
                    Some(new) => {
                        let same = new.iter().zip(&old).zip(&picks).all(|((n, o), (kind, _))| oracle::same(*kind, n, o));
                        assert!(same, "seed {seed}: {json}\n new {new:?}\n old {old:?}");
                        equal += 1;
                    }
                    None => declined_where_old_accepts += 1,
                }
            }
        }
        // the generator must exercise the comparison, and the new path must take what the old takes
        // (a decline is a documented stricter case, not the rule)
        assert!(accepted > 600, "only {accepted} of {batches} batches were accepted by the old conversion");
        assert!(equal as f64 >= 0.8 * accepted as f64, "{equal} equal of {accepted} accepted ({declined_where_old_accepts} declined)");
    }

    #[test]
    fn every_native_kind_is_compared_against_the_old_conversion_at_least_once() {
        // a clean batch of each kind: accepted by both, byte for byte
        let cells: &[(ColKind, Type, &str)] = &[
            (ColKind::Int2, Type::INT2, "[1,-1,null,32767]"),
            (ColKind::Int4, Type::INT4, "[1,-1,null,2147483647]"),
            (ColKind::Int8, Type::INT8, "[1,-1,null,9223372036854775807]"),
            (ColKind::Float4, Type::FLOAT4, "[1,1.5,null,-0.0]"),
            (ColKind::Float8, Type::FLOAT8, "[1,1.5e300,null,-0.0]"),
            (ColKind::Numeric, Type::NUMERIC, r#"[1,0.5,"12.50",null,"-0.001"]"#),
            (ColKind::Text, Type::TEXT, r#"["a","é日","q\"",null,""]"#),
            (ColKind::Bool, Type::BOOL, "[true,false,null]"),
            (ColKind::Timestamp, Type::TIMESTAMP, r#"["2024-01-02T03:04:05","2024-01-02 03:04:05.5",null]"#),
            (ColKind::Timestamptz, Type::TIMESTAMPTZ, r#"["2024-01-02T03:04:05+05:30","2024-01-02T03:04:05Z",null]"#),
            (ColKind::Date, Type::DATE, r#"["2024-01-02","0001-01-01",null]"#),
            (ColKind::Time, Type::TIME, r#"["03:04:05","03:04:05.123456",null]"#),
            (ColKind::Uuid, Type::UUID, r#"["123e4567-e89b-12d3-a456-426614174000",null]"#),
            // a JSON column's cells arrive as strings holding the JSON text
            (ColKind::Jsonb, Type::JSONB, r#"["{\"a\":1}","[1,2]","1","\"s\"",null]"#),
            (ColKind::Json, Type::JSON, r#"["{\"a\":1}","[1,2]","1","\"s\"",null]"#),
        ];
        for (kind, member, column) in cells {
            let json = format!("[{column}]");
            let picks = vec![(*kind, member.clone())];
            let rows = first_column_len(&json).unwrap();
            let new = encode(&json, &[*kind], &[member.oid()], rows).unwrap_or_else(|| panic!("{kind:?} declined {json}"));
            if *kind == ColKind::Json {
                // the per-cell conversion sends json text through the general path (it takes no
                // string for a json column); the encoder stores the text as it is
                assert!(old_path(&json, &picks).is_none());
                continue;
            }
            let old = old_path(&json, &picks).unwrap_or_else(|| panic!("{kind:?}: the old conversion refused {json}"));
            assert!(oracle::same(*kind, &new[0], &old[0]), "{kind:?}");
        }
    }

    /// A JSON cell travels as the text the caller serialised: the encoder stores that text, so a
    /// number past 64 bits keeps its digits, where the per-cell conversion parses it into an f64
    /// first and stores `1.2345678901234568e+22` (the values the oracle compares are the same
    /// f64; the stored digits differ). The one deliberate difference.
    #[test]
    fn a_json_number_past_64_bits_keeps_its_digits_where_the_per_cell_conversion_rounds() {
        let json = r#"[["12345678901234567890123"]]"#;
        let new = encode(json, &[ColKind::Jsonb], &[3802], 1).unwrap();
        assert!(new[0].ends_with(b"\x0112345678901234567890123"));
        let old = old_path(json, &[(ColKind::Jsonb, Type::JSONB)]).unwrap();
        assert!(old[0].ends_with(b"1.2345678901234568e+22"), "{:?}", String::from_utf8_lossy(&old[0]));
    }

    #[test]
    fn random_garbage_never_panics_and_stays_bounded() {
        let kinds = kinds();
        let alphabet: &[&str] = &[
            "[", "]", ",", "{", "}", "\"", "\\", "\\u", "\\ud800", "\\udc00", "null", "true", "1", "-", "e", "E", "+", ".", "0", "9",
            "\u{0}", "é", " ", "\n", "1e400", "99999999999999999999999", "\"2024-01-02T03:04:05+05:30\"", ":", "NaN",
        ];
        for seed in 1..=4000u64 {
            let mut rng = Rng(seed.wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1);
            let len = rng.below(60) as usize;
            let mut text = String::from(if rng.below(3) == 0 { "[[" } else { "" });
            for _ in 0..len {
                text.push_str(rng.pick(alphabet));
            }
            let width = 1 + rng.below(3) as usize;
            let picks: Vec<(ColKind, Type)> = (0..width).map(|_| rng.pick(&kinds).clone()).collect();
            let ks: Vec<ColKind> = picks.iter().map(|p| p.0).collect();
            let oids: Vec<u32> = picks.iter().map(|p| p.1.oid()).collect();
            let hint = rng.below(100) as usize;
            let out = std::panic::catch_unwind(|| encode(&text, &ks, &oids, hint))
                .unwrap_or_else(|_| panic!("encode panicked on {text:?} for {ks:?}"));
            if let Some(bufs) = out {
                for buf in bufs {
                    assert!(buf.len() <= 20 + (text.len() + 1) * MAX_ELEMENT, "{} bytes from {} bytes of input", buf.len(), text.len());
                }
            }
            // first_column_len is total on any text
            let _ = first_column_len(&text);
        }
    }

    #[test]
    fn hostile_numbers_and_sizes_stay_within_the_binary_numeric_limits() {
        // 1e19999 in every row: 8 rows, each element is bounded by the NUMERIC's own limit
        let json = eight(r#""1e19999""#);
        if let Some(out) = encode(&json, &[ColKind::Numeric], &[1700], 8) {
            assert!(out[0].len() <= 20 + 8 * MAX_ELEMENT);
        }
        let json = format!("[[{}]]", vec![r#""1e20001""#; 8].join(","));
        assert!(encode(&json, &[ColKind::Numeric], &[1700], 8).is_none(), "past the exponent cap it declines");
        // a lying row hint costs capacity, not correctness
        let out = encode("[[1,2,3]]", &[ColKind::Int4], &[23], 3).unwrap();
        assert_eq!(out[0].len(), 20 + 3 * 8);
        // deep nesting inside a jsonb cell is serde_json's own recursion limit, never a crash
        let deep = format!("[[{}1{}]]", "[".repeat(5000), "]".repeat(5000));
        let result = std::panic::catch_unwind(|| encode(&deep, &[ColKind::Jsonb], &[3802], 1));
        assert!(result.is_ok());
    }
}
