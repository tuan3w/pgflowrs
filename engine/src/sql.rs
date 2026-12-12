//! The SQL executor: DDL, seeding, and the five ops against tokio-postgres.
//!
//! This is the port's query engine. It builds raw SQL (the scenario is the
//! schema contract, so there is no injection surface beyond the scenario itself),
//! executes it, and hydrates rows into typed `serde_json::Value` trees that the
//! canonical serializer renders.

use crate::codec;
use crate::scenario::{ColumnSpec, Op, PortError, RelationshipSpec, Scenario};
use bytes::BufMut;
use serde_json::{json, Map, Value};
use tokio_postgres::types::{IsNull, Kind, ToSql, Type};
pub use tokio_postgres::{Client, NoTls, Row};

#[derive(Clone, Debug)]
pub enum Pg {
    Null,
    Bool(bool),
    Int(i64),
    Real(f64),
    Text(String),
    /// A BYTEA bound from its hex text, decoded to raw bytes.
    Bytes(Vec<u8>),
    Uuid(uuid::Uuid),
    Tz(time::OffsetDateTime),
    Naive(time::PrimitiveDateTime),
    NaiveDate(time::Date),
    NaiveTime(time::Time),
    /// An INTERVAL bound in PostgreSQL's 16-byte binary form: microseconds,
    /// days, months (postgres-types has no ToSql for INTERVAL).
    Interval(i64, i32, i32),
    Json(Value),
    TextArray(Vec<String>),
    /// A homogeneous array bound with the element type the server declared
    /// for the placeholder (Vec<Pg>'s ToSql encodes each element against the
    /// array's member type).
    Array(Vec<Pg>),
    /// A parameter already in its binary wire form (an array the `unnest` encoder
    /// wrote); only ever bound to the type it was written for.
    Encoded(bytes::BytesMut),
}

impl ToSql for Pg {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        // A parameter declared as a domain travels in its base type's wire form.
        if let tokio_postgres::types::Kind::Domain(base) = ty.kind() {
            return self.to_sql(base, out);
        }
        match self {
            Pg::Null => Ok(IsNull::Yes),
            Pg::Bool(b) => b.to_sql(ty, out),
            Pg::Int(i) => match *ty {
                // The exact width, not just a range check: postgres-types'
                // simple_to! macros ignore the target type, so i32::to_sql
                // always writes 4 bytes (int4_to_sql) even for INT2, and the
                // server rejects the 4-byte value as "incorrect binary data
                // format". Convert to the declared width's own Rust type.
                Type::INT2 => {
                    let v = i16::try_from(*i)
                        .map_err(|_| format!("integer {i} out of range for {ty}"))?;
                    v.to_sql(ty, out)
                }
                Type::INT4 => {
                    let v = i32::try_from(*i)
                        .map_err(|_| format!("integer {i} out of range for {ty}"))?;
                    v.to_sql(ty, out)
                }
                Type::OID => {
                    let v = u32::try_from(*i)
                        .map_err(|_| format!("integer {i} out of range for {ty}"))?;
                    v.to_sql(ty, out)
                }
                _ if is_reg_type(ty) => {
                    let v = u32::try_from(*i)
                        .map_err(|_| format!("integer {i} out of range for {ty}"))?;
                    v.to_sql(&Type::OID, out)
                }
                Type::INT8 => i.to_sql(ty, out),
                Type::NUMERIC => numeric_i64_to_sql(*i, out),
                Type::FLOAT4 => (*i as f32).to_sql(ty, out),
                Type::FLOAT8 => (*i as f64).to_sql(ty, out),
                // A bare parameter (SELECT $1) is declared text: the server
                // wants the decimal text, and 8 raw bytes read as UTF-8 fail
                // with "invalid byte sequence". Bind the decimal text; the
                // server infers the type from the context.
                _ => i.to_string().to_sql(ty, out),
            },
            Pg::Real(f) => match *ty {
                Type::NUMERIC => numeric_f64_to_sql(*f, out),
                // f64's ToSql always writes 8 bytes (float8), so a FLOAT4
                // column needs the value narrowed to f32 or the server reads
                // 8 bytes where it expects 4 ("improper binary format").
                Type::FLOAT4 => {
                    let narrow = *f as f32;
                    if narrow.is_infinite() && f.is_finite() {
                        return Err("value out of range for type real".into());
                    }
                    narrow.to_sql(ty, out)
                }
                Type::FLOAT8 => f.to_sql(ty, out),
                // A fractional number for an integer parameter converts as the
                // server's float-to-integer cast does (round half to even), the
                // result psycopg2's client-side `CAST(16.67 AS INTEGER)` gives.
                Type::INT2 | Type::INT4 | Type::INT8 => {
                    let r = f.round_ties_even();
                    let (lo, hi) = match *ty {
                        Type::INT2 => (i16::MIN as f64, i16::MAX as f64),
                        Type::INT4 => (i32::MIN as f64, i32::MAX as f64),
                        _ => (i64::MIN as f64, i64::MAX as f64),
                    };
                    // `i64::MAX as f64` is 2^63, one past the largest int8: `r as i64`
                    // would saturate it silently. The same at the other end: an integer
                    // literal below int8 (-2^63 - 1 and the ~1000 values under it) does not
                    // fit i64 and arrives as the f64 it rounds to, exactly -2^63, which
                    // `r >= lo` accepts and `r as i64` would store as int8's minimum. A float
                    // that really is -2^63 cannot be told apart, so int8 refuses that one
                    // value (int8's own minimum travels as an integer, not through here).
                    let ambiguous_int8_minimum = *ty == Type::INT8 && r <= lo;
                    if !(r >= lo && r <= hi)
                        || r >= 9_223_372_036_854_775_808.0
                        || ambiguous_int8_minimum
                    {
                        return Err(format!("{f} is out of range for type {}", ty.name()).into());
                    }
                    Pg::Int(r as i64).to_sql(ty, out)
                }
                // A declared-text parameter binds as text; the server's
                // column type decides the rest.
                _ => f.to_string().to_sql(ty, out),
            },
            // A NUMERIC column bound from a JSON string ("123.45") or number
            // needs the base-10000 binary form; the driver's text encoding is
            // rejected by the server ("invalid sign in external numeric value").
            Pg::Text(s) => match *ty {
                Type::NUMERIC => numeric_text_to_sql(s, out),
                // A float column bound from text ("NaN", "Infinity": JSON cannot
                // carry them as numbers) needs the binary float, not the text bytes.
                Type::FLOAT8 => {
                    let v = s
                        .trim()
                        .parse::<f64>()
                        .map_err(|_| format!("invalid input syntax for type double precision: {s:?}"))?;
                    if v.is_infinite() && !s.to_ascii_lowercase().contains("inf") {
                        return Err(format!("{s:?} is out of range for type double precision").into());
                    }
                    v.to_sql(ty, out)
                }
                Type::FLOAT4 => {
                    let v = s
                        .trim()
                        .parse::<f32>()
                        .map_err(|_| format!("invalid input syntax for type real: {s:?}"))?;
                    if v.is_infinite() && !s.to_ascii_lowercase().contains("inf") {
                        return Err(format!("{s:?} is out of range for type real").into());
                    }
                    v.to_sql(ty, out)
                }
                _ => s.to_sql(ty, out),
            },
            // A BYTEA column bound from its hex text: decode to raw bytes so
            // the server stores the bytes, not the hex string's characters.
            Pg::Bytes(b) => b.to_sql(ty, out),
            Pg::Uuid(u) => u.to_sql(ty, out),
            Pg::Tz(t) => match utc_moment(*t) {
                Some(utc) => utc.to_sql(&Type::TIMESTAMP, out),
                None => Err("timestamp out of range".into()),
            },
            Pg::Naive(t) => t.to_sql(ty, out),
            Pg::NaiveDate(d) => d.to_sql(ty, out),
            Pg::NaiveTime(t) => t.to_sql(ty, out),
            Pg::Interval(us, day, month) => {
                // PostgreSQL's TimeIntervalADT: int64 time (microseconds),
                // int32 day, int32 month, big-endian.
                out.put_i64(*us);
                out.put_i32(*day);
                out.put_i32(*month);
                Ok(IsNull::No)
            }
            Pg::Json(v) => v.to_sql(ty, out),
            Pg::TextArray(a) => a.to_sql(ty, out),
            Pg::Array(a) => a.to_sql(ty, out),
            Pg::Encoded(bytes) => {
                out.put_slice(bytes);
                Ok(IsNull::No)
            }
        }
    }
    fn accepts(_ty: &Type) -> bool {
        true
    }
    tokio_postgres::types::to_sql_checked!();
}

fn to_pg(col: &ColumnSpec, v: &Value) -> Pg {
    if v.is_null() {
        return Pg::Null;
    }

    match col.col_type.as_str() {
        "uuid" => v
            .as_str()
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
            .map(Pg::Uuid)
            .unwrap_or(Pg::Null),
        "int" => v.as_i64().map(Pg::Int).unwrap_or(Pg::Null),
        "bool" => v.as_bool().map(Pg::Bool).unwrap_or(Pg::Null),
        "float" => v.as_f64().map(Pg::Real).unwrap_or(Pg::Null),
        "jsonb" | "json" => Pg::Json(v.clone()),
        "array_text" => v
            .as_array()
            .map(|a| {
                Pg::TextArray(
                    a.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .collect(),
                )
            })
            .unwrap_or(Pg::Null),
        "timestamptz" => v
            .as_str()
            .and_then(parse_timestamptz)
            .map(Pg::Tz)
            .unwrap_or(Pg::Null),
        "timestamp" => v
            .as_str()
            .and_then(parse_timestamp)
            .map(Pg::Naive)
            .unwrap_or(Pg::Null),
        "date" => v
            .as_str()
            .and_then(|s| {
                time::Date::parse(s, &time::format_description::well_known::Iso8601::DATE).ok()
            })
            .map(Pg::NaiveDate)
            .unwrap_or(Pg::Null),
        "time" => v
            .as_str()
            .and_then(|s| {
                time::Time::parse(s, &time::format_description::well_known::Iso8601::TIME).ok()
            })
            .map(Pg::NaiveTime)
            .unwrap_or(Pg::Null),
        _ => v
            .as_str()
            .map(|s| Pg::Text(s.to_string()))
            .unwrap_or(Pg::Null),
    }
}

/// The UTC moment of `t`, as the naive value the wire stores; `None` when the UTC value is
/// outside the years `time` represents (`9999-12-31T23:00:00-05:00` is in year 10000).
/// `OffsetDateTime::to_sql` would panic there.
pub fn utc_moment(t: time::OffsetDateTime) -> Option<time::PrimitiveDateTime> {
    let utc = t.checked_to_offset(time::UtcOffset::UTC)?;
    Some(time::PrimitiveDateTime::new(utc.date(), utc.time()))
}

/// Convert a JSON value to a `Pg` parameter for raw SQL execution. Unlike
/// `to_pg`, this has no column spec, so it infers the type from the JSON shape:
/// numbers become Int or Real, strings become Text (the driver casts via the
/// `$n::TYPE` placeholder when a cast is needed), bools become Bool, arrays
/// become a Text holding the array's PostgreSQL text literal (the element type
/// is unknown here; `json_to_pg_typed` re-encodes for a declared array type),
/// objects become Json.
pub fn json_to_pg(v: &Value) -> Pg {
    match v {
        Value::Null => Pg::Null,
        Value::Bool(b) => Pg::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Pg::Int(i)
            } else if let Some(u) = n.as_u64() {
                // beyond int8: its digits, so that a NUMERIC keeps every one and an
                // integer column refuses it, instead of a float rounding it
                Pg::Text(u.to_string())
            } else if let Some(f) = n.as_f64() {
                Pg::Real(f)
            } else {
                Pg::Null
            }
        }
        Value::String(s) => Pg::Text(s.clone()),
        Value::Array(_) => Pg::Text(array_text_literal(v)),
        Value::Object(_) => Pg::Json(v.clone()),
    }
}

/// Render a JSON array as a PostgreSQL array text literal (`{a,b,c}`), the
/// form the server parses for an array-typed parameter and the form psycopg
/// sends for a list bound to a text parameter. Each element is rendered by its
/// JSON shape (an int as its digits, a string quoted when it holds a character
/// that needs quoting, a bool as `t`/`f`, null as `NULL`); a nested array is
/// rendered recursively (PostgreSQL allows one level of nesting, and the
/// server rejects a ragged one with a proper error, not a crash).
pub fn array_text_literal(v: &Value) -> String {
    let items = match v.as_array() {
        Some(a) => a,
        None => return "{}".to_string(),
    };
    let mut out = String::from("{");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&array_element_literal(item));
    }
    out.push('}');
    out
}

/// One element of an array text literal: a nested array recurses, everything
/// else renders by its JSON shape. PostgreSQL's array-in text form quotes an
/// element that holds a comma, a brace, a quote, a backslash, whitespace, or
/// is empty; a bare word needs no quotes.
fn array_element_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => (if *b { "t" } else { "f" }).to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => array_quote_text(s),
        Value::Array(_) => array_text_literal(v),
        Value::Object(_) => array_quote_text(&v.to_string()),
    }
}

/// Quote one text element of an array literal the way PostgreSQL's array-in
/// parser expects: bare when it is a run of safe characters, else double-
/// quoted with backslash and quote escaped.
fn array_quote_text(s: &str) -> String {
    let needs_quotes = s.is_empty()
        || s.eq_ignore_ascii_case("null")
        || s.contains(['{', '}', ',', '"', '\\', ' ', '\t', '\n', '\r', '\x0b', '\x0c']);
    if !needs_quotes {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        if ch == '"' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// A parameter bound with the type the server declared for that `$n` placeholder
/// (from the Parse response). The plain `Pg` variants bind with a width the
/// driver infers, which mismatches a narrower column (a JSON number binds as
/// i64, and a SMALLINT column refuses it: "incorrect binary data format"). The
/// server's declared type removes the guess: an int2 column declares INT2, and
/// the value binds as INT2.
#[derive(Clone, Debug)]
pub struct TypedPg {
    pub value: Pg,
    /// The declared type of this placeholder, when the server told us one.
    pub declared: Option<Type>,
}

/// The `reg*` object-identifier aliases: binary wire form is the 4-byte OID,
/// text form is the object's name.
fn is_reg_type(ty: &Type) -> bool {
    matches!(
        *ty,
        Type::REGPROC
            | Type::REGPROCEDURE
            | Type::REGOPER
            | Type::REGOPERATOR
            | Type::REGCLASS
            | Type::REGTYPE
            | Type::REGCONFIG
            | Type::REGDICTIONARY
            | Type::REGNAMESPACE
            | Type::REGROLE
            | Type::REGCOLLATION
    )
}

/// Whether `value` bound to a placeholder declared `target` travels in text
/// format: the server parses its text form. That is every value whose declared
/// type has no binary encoder here (inet, money, bit, hstore, enums, ranges,
/// ...: a user type's OID is only known from the server, so this is decided by
/// what the engine *can* encode, not by a list of exotic types), every string
/// bound to a type it cannot encode from text (a UUID or a timestamp that did
/// not parse client-side, an array literal), and any bare parameter, which the
/// server declares with OID 0 ("unspecified").
fn binds_as_text(value: &Pg, target: &Type) -> bool {
    let base = codec::resolve(target);
    if base.oid() == 0 || base.name() == "unknown" {
        return true;
    }
    match value {
        Pg::Null => false,
        Pg::Text(_) => {
            matches!(base.kind(), Kind::Array(_))
                || !matches!(
                    *base,
                    Type::TEXT
                        | Type::VARCHAR
                        | Type::BPCHAR
                        | Type::NAME
                        | Type::NUMERIC
                        | Type::FLOAT4
                        | Type::FLOAT8
                        | Type::BYTEA
                )
        }
        Pg::Int(_) | Pg::Real(_) => !codec::is_binary_scalar(base) && !is_reg_type(base),
        Pg::Bool(_) => !matches!(*base, Type::BOOL),
        Pg::Json(_) => !matches!(*base, Type::JSON | Type::JSONB),
        _ => false,
    }
}

/// The text form `binds_as_text` values are sent as.
fn text_form(value: &Pg) -> Option<String> {
    match value {
        Pg::Text(s) => Some(s.clone()),
        Pg::Int(i) => Some(i.to_string()),
        Pg::Real(f) => Some(f.to_string()),
        Pg::Bool(b) => Some((if *b { "true" } else { "false" }).to_string()),
        Pg::Json(v) => Some(v.to_string()),
        _ => None,
    }
}

impl ToSql for TypedPg {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        // The driver passes the column/param type it is binding to; prefer the
        // server-declared type when we have one, else the type it hands us.
        let target = self.declared.as_ref().unwrap_or(ty);
        if binds_as_text(&self.value, target) {
            if let Some(text) = text_form(&self.value) {
                out.put_slice(text.as_bytes());
                return Ok(IsNull::No);
            }
        }
        self.value.to_sql(target, out)
    }
    fn accepts(_ty: &Type) -> bool {
        true
    }
    fn encode_format(&self, ty: &Type) -> tokio_postgres::types::Format {
        let target = self.declared.as_ref().unwrap_or(ty);
        if binds_as_text(&self.value, target) {
            tokio_postgres::types::Format::Text
        } else {
            tokio_postgres::types::Format::Binary
        }
    }
    tokio_postgres::types::to_sql_checked!();
}

/// Convert a JSON value to a `TypedPg`, binding integers to the server-declared
/// integer width (INT2/INT4/INT8) when known, else letting the driver infer.
/// A UUID column declared by the server parses the JSON string into a `Uuid`
/// (the driver's text encoding is not a valid UUID binary); an INTERVAL column
/// parses the JSON string into the driver's interval text form.
pub fn json_to_pg_typed(v: &Value, declared: Option<&Type>) -> TypedPg {
    let mut value = json_to_pg(v);
    if let Some(declared) = declared {
        let declared = codec::resolve(declared);
        if matches!(*declared, Type::JSON | Type::JSONB)
            && matches!(v, Value::Number(_) | Value::Bool(_))
        {
            value = Pg::Json(v.clone());
        }
        if let Pg::Text(s) = &value {
            // The driver's text encoding is not a valid binary for these
            // declared types, so parse the JSON string into the typed value:
            // UUID, DATE, TIME, TIMESTAMP, TIMESTAMPTZ, JSONB, JSON, INTERVAL.
            // A value that does not parse stays Text (the driver then reports
            // the mismatch).
            match *declared {
                Type::UUID => {
                    if let Ok(u) = uuid::Uuid::parse_str(s) {
                        value = Pg::Uuid(u);
                    }
                }
                Type::DATE => {
                    if let Ok(d) =
                        time::Date::parse(s, &time::format_description::well_known::Iso8601::DATE)
                    {
                        value = Pg::NaiveDate(d);
                    }
                }
                Type::TIME => {
                    if let Ok(t) =
                        time::Time::parse(s, &time::format_description::well_known::Iso8601::TIME)
                    {
                        value = Pg::NaiveTime(t);
                    }
                }
                Type::TIMESTAMP => {
                    if let Some(t) = parse_timestamp(s) {
                        value = Pg::Naive(t);
                    }
                }
                Type::TIMESTAMPTZ => {
                    if let Some(t) = parse_timestamptz(s) {
                        value = Pg::Tz(t);
                    }
                }
                Type::JSONB => {
                    // A JSONB column bound from a JSON string (the DBAPI
                    // serialises a dict to its JSON text) needs the jsonb
                    // binary form, not the text encoding. A JSON column keeps
                    // the string: json stores its input text verbatim
                    // (spacing, key order, duplicate keys), so the server
                    // must read exactly what the caller sent.
                    if let Ok(parsed) = serde_json::from_str::<Value>(s) {
                        value = Pg::Json(parsed);
                    }
                }
                Type::INTERVAL => {
                    // An INTERVAL column bound from a JSON string (the DBAPI
                    // serialises a timedelta to an ISO-8601 duration) binds in
                    // PostgreSQL's 16-byte binary form: months (years folded
                    // in), days, and microseconds. The driver has no ToSql for
                    // INTERVAL, so the engine encodes it.
                    if let Some(d) = parse_iso8601_duration(s) {
                        value = Pg::Interval(
                            interval_micros(&d),
                            interval_days(&d),
                            interval_months(&d),
                        );
                    }
                }
                Type::BYTEA => {
                    // A BYTEA column bound from its hex text (the DBAPI
                    // serialises bytes to hex): decode back to raw bytes so
                    // the server stores the bytes, not the hex characters.
                    if let Some(b) = hex_decode(s) {
                        value = Pg::Bytes(b);
                    }
                }
                _ => {}
            }
        }
        // A JSON array bound to an array placeholder: encode each element
        // with the member type the server declared, so an int[] column gets
        // int4 elements and a float8[] column float8 elements (a text array
        // bound to int[] silently stores nothing). Only a flat array of a
        // type with a binary encoder goes that way; nested arrays (a
        // multi-dimensional value) and arrays of any other type bind as the
        // array's text literal, which the server parses against the declared
        // type. A JSON array bound to a NON-array placeholder (a bare SELECT
        // $1 the server declares text, a jsonb column) binds as the array's
        // text literal or JSON text, never as a Vec: postgres-types' slice
        // ToSql panics on a non-array target type, which would abort the
        // whole process.
        if let Value::Array(items) = v {
            match declared.kind() {
                Kind::Array(member)
                    if codec::is_binary_scalar(member)
                        && (matches!(*codec::resolve(member), Type::JSON | Type::JSONB)
                            || !items.iter().any(Value::is_array)) =>
                {
                    let member = member.clone();
                    value = Pg::Array(
                        items
                            .iter()
                            .map(|x| json_to_pg_typed(x, Some(&member)).value)
                            .collect(),
                    );
                }
                Kind::Array(_) => {
                    value = Pg::Text(array_text_literal(v));
                }
                _ => {
                    // Not an array placeholder: the server wants a scalar.
                    // A JSON array is either a jsonb/json value (bind the JSON
                    // text) or a text-declared parameter (bind the array's
                    // PostgreSQL text literal, the form psycopg sends).
                    match *declared {
                        Type::JSONB | Type::JSON => {
                            value = Pg::Json(v.clone());
                        }
                        _ => {
                            value = Pg::Text(array_text_literal(v));
                        }
                    }
                }
            }
        }
    }
    TypedPg {
        value,
        declared: declared.cloned(),
    }
}

/// Decode a hex string (the DBAPI's bytes serialisation) to raw bytes. An
/// odd-length string or a non-hex character returns None, and the caller
/// binds the original text (the server then reports the mismatch).
pub fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.chunks(2) {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push((hi * 16 + lo) as u8);
    }
    Some(out)
}

/// The microsecond component of PostgreSQL's binary interval: the time part
/// (hours, minutes, seconds, microseconds) folded to microseconds, signed by
/// the duration's sign.
pub fn interval_micros(d: &IsoDuration) -> i64 {
    let us = d.hours * 3_600_000_000 + d.minutes * 60_000_000 + d.seconds * 1_000_000 + d.micros;
    if d.negative {
        -us
    } else {
        us
    }
}

/// The day component of PostgreSQL's binary interval, signed.
pub fn interval_days(d: &IsoDuration) -> i32 {
    let days = d.days as i32;
    if d.negative {
        -days
    } else {
        days
    }
}

/// The month component of PostgreSQL's binary interval: years folded into
/// months (12 per year), signed. A timedelta carries no calendar part, so this
/// is zero for the DBAPI's serialisation; it is here for a full ISO-8601
/// duration with a calendar part.
pub fn interval_months(d: &IsoDuration) -> i32 {
    let months = (d.years * 12 + d.months) as i32;
    if d.negative {
        -months
    } else {
        months
    }
}

/// A parsed ISO-8601 duration in its calendar components. PostgreSQL's
/// interval splits years/months (calendar) from days/time (absolute), and so
/// does this; a duration with no calendar part carries only the time part.
#[derive(Default, Clone, Copy, Debug)]
pub struct IsoDuration {
    pub years: i64,
    pub months: i64,
    pub days: i64,
    pub hours: i64,
    pub minutes: i64,
    pub seconds: i64,
    pub micros: i64,
    pub negative: bool,
}

/// Parse an ISO-8601 duration ("P[n]Y[n]M[n]DT[n]H[n]M[n[S]]", with an
/// optional leading '-'). Returns None when the string is not a duration.
pub fn parse_iso8601_duration(s: &str) -> Option<IsoDuration> {
    let mut d = IsoDuration::default();
    let mut rest = s;
    if let Some(r) = rest.strip_prefix('-') {
        d.negative = true;
        rest = r;
    } else if let Some(r) = rest.strip_prefix('+') {
        rest = r;
    }
    rest = rest.strip_prefix('P')?;
    // Split the date (calendar) part from the time part at 'T'.
    let (date_part, time_part) = match rest.find('T') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None => (rest, ""),
    };
    if date_part.is_empty() && time_part.is_empty() {
        return None;
    }
    let mut cur = String::new();
    let mut unit: Option<char> = None;
    for ch in date_part.chars() {
        match ch {
            'Y' | 'M' | 'D' | 'W' => {
                if cur.is_empty() {
                    return None;
                }
                let n: i64 = cur.parse().ok()?;
                match unit.unwrap_or(ch) {
                    'Y' => d.years = n,
                    'M' => d.months = n,
                    'W' => d.days += n * 7,
                    'D' => d.days += n,
                    _ => return None,
                }
                cur.clear();
                unit = None;
            }
            c if c.is_ascii_digit() || c == '.' => cur.push(c),
            _ => return None,
        }
    }
    // The time part: [n]H[n]M[n[S]] with an optional fractional seconds.
    let mut cur = String::new();
    let mut unit: Option<char> = None;
    for ch in time_part.chars() {
        match ch {
            'H' | 'M' | 'S' => {
                if cur.is_empty() {
                    return None;
                }
                let n: f64 = cur.parse().ok()?;
                let whole = n.floor() as i64;
                let frac = (n - n.floor()).abs();
                match unit.unwrap_or(ch) {
                    'H' => d.hours = whole,
                    'M' => d.minutes = whole,
                    'S' => {
                        d.seconds = whole;
                        d.micros = (frac * 1_000_000.0).round() as i64;
                    }
                    _ => return None,
                }
                cur.clear();
                unit = None;
            }
            c if c.is_ascii_digit() || c == '.' => cur.push(c),
            _ => return None,
        }
    }
    Some(d)
}

/// Parse an ISO-8601 datetime for a timestamptz column. A naive value (no
/// offset) is interpreted as UTC, matching the oracle's `_parse_dt(tz=True)`.
/// A space instead of the 'T' separator ("2026-12-07 10:30:00", PostgreSQL's
/// own text form) is accepted.
pub fn parse_timestamptz(s: &str) -> Option<time::OffsetDateTime> {
    let iso_dt = time::format_description::well_known::Iso8601::DEFAULT;
    if let Ok(t) = time::OffsetDateTime::parse(s, &iso_dt) {
        return Some(t);
    }
    // Naive: parse as date + time, then attach UTC.
    if let Ok(t) = time::PrimitiveDateTime::parse(&normalize_dt(s), &iso_dt) {
        return Some(t.assume_offset(time::UtcOffset::UTC));
    }
    None
}

/// Parse an ISO-8601 datetime for a timestamp (naive) column. An offset is
/// dropped, matching the oracle's `_parse_dt(tz=False)`. A space instead of
/// the 'T' separator is accepted.
pub fn parse_timestamp(s: &str) -> Option<time::PrimitiveDateTime> {
    let iso_dt = time::format_description::well_known::Iso8601::DEFAULT;
    if let Ok(t) = time::PrimitiveDateTime::parse(s, &iso_dt) {
        return Some(t);
    }
    // Has an offset: parse as OffsetDateTime, then drop the offset.
    if let Ok(off) = time::OffsetDateTime::parse(s, &iso_dt) {
        return Some(time::PrimitiveDateTime::new(off.date(), off.time()));
    }
    time::PrimitiveDateTime::parse(&normalize_dt(s), &iso_dt).ok()
}

/// Replace a single space separating date and time with 'T', so
/// "2026-12-07 10:30:00" parses as ISO-8601. Only the first space after a
/// 10-character date prefix is touched; other spaces are left alone.
fn normalize_dt(s: &str) -> String {
    let b = s.as_bytes();
    if b.len() > 11 && b[4] == b'-' && b[7] == b'-' && b[10] == b' ' {
        let mut out = String::with_capacity(s.len());
        out.push_str(&s[..10]);
        out.push('T');
        out.push_str(&s[11..]);
        return out;
    }
    s.to_string()
}

/// The Postgres type name to cast a placeholder to, so the driver's binary
/// encoding matches the column (an i64 bind for an INTEGER column mismatches).
fn pg_cast(col_type: &str) -> &'static str {
    match col_type {
        "uuid" => "UUID",
        "varchar" | "text" => "TEXT",
        "int" => "INTEGER",
        "bool" => "BOOLEAN",
        "float" => "DOUBLE PRECISION",
        "timestamptz" => "TIMESTAMPTZ",
        "timestamp" => "TIMESTAMP",
        "date" => "DATE",
        "time" => "TIME",
        "jsonb" => "JSONB",
        "json" => "JSON",
        "array_text" => "TEXT[]",
        _ => "TEXT",
    }
}

/// A typed placeholder: `$n::TYPE` so the driver's binary encoding matches the
/// column type (an i64 bind for an INTEGER column otherwise mismatches).
fn typed_ph(n: usize, col_type: &str) -> String {
    format!("${n}::{}", pg_cast(col_type))
}

/// The PostgreSQL type OID the driver declares for a parameter of this column
/// type. `query_typed` binds each parameter with its declared type, so the
/// binary encoding matches the column (an i64 bind for an INTEGER column would
/// otherwise mismatch). The same col_type set `pg_cast` covers, so the two stay
/// in step.
fn pg_type_oid(col_type: &str) -> Type {
    match col_type {
        "uuid" => Type::UUID,
        "varchar" | "text" => Type::TEXT,
        "int" => Type::INT4,
        "bool" => Type::BOOL,
        "float" => Type::FLOAT8,
        "timestamptz" => Type::TIMESTAMPTZ,
        "timestamp" => Type::TIMESTAMP,
        "date" => Type::DATE,
        "time" => Type::TIME,
        "jsonb" => Type::JSONB,
        "json" => Type::JSON,
        "array_text" => Type::TEXT_ARRAY,
        _ => Type::TEXT,
    }
}

/// Build the `(value, Type)` pairs the typed protocol needs from a list of
/// `Pg` values and their column types (parallel slices).
fn typed_params<'a>(params: &'a [Pg], col_types: &[String]) -> Vec<(&'a (dyn ToSql + Sync), Type)> {
    params
        .iter()
        .zip(col_types.iter())
        .map(|(v, t)| (v as &(dyn ToSql + Sync), pg_type_oid(t)))
        .collect()
}
/// Render a JSON seed value as a PostgreSQL literal for inlining into a
/// `batch_execute` statement (the simple-query protocol carries no parameters, and
/// seed values are trusted corpus literals). Each column type maps to the literal
/// form the server would parse for that column; strings are single-quoted with
/// embedded quotes doubled. `NULL` renders as the literal `NULL`.
fn sql_literal(col: &ColumnSpec, v: &Value) -> String {
    if v.is_null() {
        return "NULL".to_string();
    }
    match col.col_type.as_str() {
        "int" => v
            .as_i64()
            .map(|i| i.to_string())
            .unwrap_or_else(|| quote(v.to_string())),
        "float" => v
            .as_f64()
            .map(|f| f.to_string())
            .unwrap_or_else(|| quote(v.to_string())),
        "bool" => v
            .as_bool()
            .map(|b| if b { "TRUE" } else { "FALSE" }.to_string())
            .unwrap_or_else(|| quote(v.to_string())),
        "uuid" | "timestamptz" | "timestamp" | "date" | "time" => v
            .as_str()
            .map(|s| quote(s.to_string()))
            .unwrap_or_else(|| quote(v.to_string())),
        "jsonb" | "json" => {
            // The server casts a quoted JSON text literal to jsonb on insert.
            quote(v.to_string())
        }
        "array_text" => match v.as_array() {
            Some(items) => {
                // Postgres array literal '{a,b}'. An element that contains a comma,
                // brace, quote, backslash or space is wrapped in double quotes with
                // " and \ escaped, keeping the whole literal a valid SQL string.
                let inner = items
                    .iter()
                    .map(|x| {
                        let s = x.as_str().unwrap_or("");
                        let needs_quote = s.is_empty()
                            || s.contains(',')
                            || s.contains('{')
                            || s.contains('}')
                            || s.contains('\\')
                            || s.contains('"')
                            || s.contains('\'')
                            || s.contains(' ');
                        if needs_quote {
                            format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
                        } else {
                            s.to_string()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                format!("'{{{}}}'::text[]", inner)
            }
            None => quote(v.to_string()),
        },
        // text and anything unrecognised: a quoted string literal.
        _ => v
            .as_str()
            .map(|s| quote(s.to_string()))
            .unwrap_or_else(|| quote(v.to_string())),
    }
}

/// Single-quote a string literal, doubling embedded single quotes (the standard
/// SQL escaping the simple-query protocol requires; there are no bind params here).
fn quote(s: String) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The connection's transaction state as the batch hands it from one scenario to
/// the next. The trailing `ROLLBACK` is the scenario's only cleanup, so the batch
/// defers it: the next scenario's preamble leads with it
/// (`ROLLBACK;BEGIN;<seed INSERTs>`), which removes one whole round-trip per
/// scenario from the measured batch. `Nothing` is the only state in which the
/// caller may run autocommit DDL: the batch schema's CREATEs and `finish`'s DROP
/// SCHEMA would otherwise land inside the still-open transaction and be destroyed
/// by the deferred discard.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Trailing {
    /// Transaction open; its contents must still be discarded.
    Open,
    /// Transaction already discarded (or never opened) by a failure path.
    Rollback,
    /// No transaction in flight.
    Nothing,
}

/// The `ROLLBACK` that settles an open transaction, or nothing. `run_batched` puts
/// it at the FRONT of the preamble, so the previous scenario's deferred transaction
/// is discarded before this one's DDL and seed run.
pub fn discard_prefix(trailing: Trailing) -> &'static str {
    match trailing {
        Trailing::Open => "ROLLBACK;",
        Trailing::Rollback | Trailing::Nothing => "",
    }
}

/// What to send when a scenario's seed cannot be rendered: a bare `BEGIN`. The
/// deferred discard (if any) and any deferred DDL are prepended by the caller.
pub fn bare_begin() -> String {
    "BEGIN".to_string()
}

/// Build the scenario transaction — `BEGIN` plus one multi-row `INSERT` per
/// seeded table — so the entire seed costs a single round-trip instead of one per
/// table. Values are inlined literals (seed data is trusted corpus input; see
/// `sql_literal`). The deferred discard and DDL are NOT here: `run_batched` puts
/// them in front of the `BEGIN`.
///
/// `Err` means the seed names something this renderer cannot handle (a table
/// outside the schema, a non-array value, a non-object row, a column the table
/// does not declare); the caller then sends `bare_begin` instead.
pub fn seed_body(scenario: &Scenario) -> Result<String, String> {
    let mut stmts = String::new();
    stmts.push_str("BEGIN");
    // The pre-fold tree's contract, exactly: the first seed it cannot render
    // abandons the WHOLE seed and is a scenario error.
    if let Some(seed) = scenario.seed.as_ref() {
        for (table, rows_val) in seed {
            if scenario.table(table).is_none() {
                return Err(format!("seed: table {table} not in schema"));
            }
            let Some(rows) = rows_val.as_array().filter(|r| !r.is_empty()) else {
                continue;
            };
            // Union of column names across the table's rows, in first-seen order.
            let mut col_order: Vec<String> = Vec::new();
            let mut row_objs: Vec<&serde_json::Map<String, Value>> = Vec::new();
            for row in rows {
                let Some(obj) = row.as_object() else {
                    return Err(format!("seed: {table} row is not an object"));
                };
                for cname in obj.keys() {
                    if !col_order.contains(cname) {
                        col_order.push(cname.clone());
                    }
                }
                row_objs.push(obj);
            }
            let mut col_specs: Vec<&ColumnSpec> = Vec::with_capacity(col_order.len());
            for cname in &col_order {
                match scenario.column(table, cname) {
                    Some(c) => col_specs.push(c),
                    None => return Err(format!("seed: {table}.{cname} not a column")),
                }
            }
            let col_list = col_order
                .iter()
                .map(|c| ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let mut values = String::new();
            for (r, obj) in row_objs.iter().enumerate() {
                if r > 0 {
                    values.push(',');
                }
                values.push('(');
                for (ci, cname) in col_order.iter().enumerate() {
                    if ci > 0 {
                        values.push(',');
                    }
                    match obj.get(cname) {
                        Some(v) => values.push_str(&sql_literal(col_specs[ci], v)),
                        None => values.push_str("DEFAULT"),
                    }
                }
                values.push(')');
            }
            stmts.push_str(&format!(
                "; INSERT INTO {} ({}) VALUES {}",
                ident(table),
                col_list,
                values
            ));
        }
    }
    Ok(stmts)
}

pub enum OpError {
    Envelope(String),
    Fatal(PortError),
}

impl From<tokio_postgres::Error> for OpError {
    fn from(e: tokio_postgres::Error) -> Self {
        OpError::Envelope(classify_pg_error(&e))
    }
}

/// Walk a tokio-postgres error chain to a readable message (the top-level Debug
/// is just "db error"; the detail is in the source chain).
pub fn pg_detail(e: &tokio_postgres::Error) -> String {
    use std::error::Error as _;
    let mut msg = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        msg = format!("{msg}: {s}");
        source = s.source();
    }
    msg
}

fn classify_pg_error(e: &tokio_postgres::Error) -> String {
    use tokio_postgres::error::SqlState;
    let code = e.code();
    if matches!(
        code,
        Some(&SqlState::UNIQUE_VIOLATION)
            | Some(&SqlState::FOREIGN_KEY_VIOLATION)
            | Some(&SqlState::NOT_NULL_VIOLATION)
            | Some(&SqlState::CHECK_VIOLATION)
    ) {
        return "IntegrityError".to_string();
    }
    "StatementError".to_string()
}

pub async fn connect(dsn: &str) -> Result<Client, PortError> {
    connect_with(dsn, &[]).await
}

/// Connect with extra server startup parameters (libpq's `application_name`,
/// `search_path`, ...). These travel in the connection startup packet, so they
/// are set before any statement and survive every ROLLBACK — unlike a
/// post-connect `SET`, which a transaction rollback undoes.
pub async fn connect_with(dsn: &str, params: &[(&str, &str)]) -> Result<Client, PortError> {
    connect_watched(dsn, params).await.map(|(client, _)| client)
}

pub(crate) fn build_config(
    dsn: &str,
    params: &[(&str, &str)],
) -> Result<tokio_postgres::config::Config, PortError> {
    let mut config: tokio_postgres::config::Config = dsn
        .parse()
        .map_err(|e| PortError(format!("connect: {e}")))?;
    for (key, value) in params {
        match *key {
            "application_name" => {
                config.application_name(*value);
            }
            "search_path" => {
                let ours = format!("-csearch_path={}", escape_option_value(value));
                let options = match config.get_options() {
                    Some(existing) if !existing.is_empty() => format!("{existing} {ours}"),
                    _ => ours,
                };
                config.options(&options);
            }
            other => {
                return Err(PortError(format!(
                    "unsupported startup parameter {other}"
                )));
            }
        }
    }
    Ok(config)
}

/// A value of the `options` startup parameter. The server splits `options` at white space and reads a backslash
/// as an escape, so both are escaped: the value stays one value and cannot add an option of its own.
fn escape_option_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if c == '\\' || c.is_whitespace() {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// The socket a connection runs over, for a caller that wants to wait on it
/// from its own event loop instead of blocking in the runtime.
pub struct Watch {
    pub fd: i32,
    /// True while the connection has bytes it could not write yet (the socket
    /// buffer is full): the caller must then also wait for writability, or a
    /// large request never reaches the server.
    pub write_blocked: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

enum Raw {
    Tcp(tokio::net::TcpStream),
    Unix(tokio::net::UnixStream),
}

struct WatchedStream {
    raw: Raw,
    write_blocked: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl WatchedStream {
    fn note<T>(&self, p: std::task::Poll<T>) -> std::task::Poll<T> {
        self.write_blocked
            .store(p.is_pending(), std::sync::atomic::Ordering::Relaxed);
        p
    }
}

impl tokio::io::AsyncRead for WatchedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut self.raw {
            Raw::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Raw::Unix(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for WatchedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let p = match &mut self.raw {
            Raw::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Raw::Unix(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        };
        self.note(p)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let p = match &mut self.raw {
            Raw::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
            Raw::Unix(s) => std::pin::Pin::new(s).poll_flush(cx),
        };
        self.note(p)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut self.raw {
            Raw::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Raw::Unix(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

async fn open_tcp(
    config: &tokio_postgres::config::Config,
    host: &str,
    port: u16,
) -> std::io::Result<tokio::net::TcpStream> {
    let dial = async {
        let mut last = None;
        for addr in tokio::net::lookup_host((host, port)).await? {
            match tokio::net::TcpStream::connect(addr).await {
                Ok(s) => return Ok(s),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "could not resolve any addresses",
            )
        }))
    };
    let stream = match config.get_connect_timeout() {
        Some(t) => tokio::time::timeout(*t, dial)
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"))??,
        None => dial.await?,
    };
    stream.set_nodelay(true)?;
    let sock = socket2::SockRef::from(&stream);
    if let Some(t) = config.get_tcp_user_timeout() {
        sock.set_tcp_user_timeout(Some(*t))?;
    }
    if config.get_keepalives() {
        let mut ka = socket2::TcpKeepalive::new().with_time(config.get_keepalives_idle());
        if let Some(i) = config.get_keepalives_interval() {
            ka = ka.with_interval(i);
        }
        if let Some(r) = config.get_keepalives_retries() {
            ka = ka.with_retries(r);
        }
        sock.set_tcp_keepalive(&ka)?;
    }
    Ok(stream)
}

/// Open the one socket a single-host, TLS-free connection uses, so its fd is
/// known. Anything else (several hosts, a hostaddr, target_session_attrs) or
/// any failure returns None and the caller connects the stock way, which
/// reproduces the error.
async fn open_watched(
    config: &tokio_postgres::config::Config,
) -> Option<(WatchedStream, Watch)> {
    use std::os::fd::AsRawFd;
    use tokio_postgres::config::{Host, TargetSessionAttrs};
    let hosts = config.get_hosts();
    if hosts.len() != 1
        || !config.get_hostaddrs().is_empty()
        || config.get_target_session_attrs() != TargetSessionAttrs::Any
    {
        return None;
    }
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let raw = match &hosts[0] {
        Host::Tcp(h) => Raw::Tcp(open_tcp(config, h, port).await.ok()?),
        Host::Unix(dir) => {
            let path = dir.join(format!(".s.PGSQL.{port}"));
            let connect = tokio::net::UnixStream::connect(path);
            let s = match config.get_connect_timeout() {
                Some(t) => tokio::time::timeout(*t, connect).await.ok()?.ok()?,
                None => connect.await.ok()?,
            };
            Raw::Unix(s)
        }
    };
    let fd = match &raw {
        Raw::Tcp(s) => s.as_raw_fd(),
        Raw::Unix(s) => s.as_raw_fd(),
    };
    let write_blocked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    Some((
        WatchedStream {
            raw,
            write_blocked: write_blocked.clone(),
        },
        Watch { fd, write_blocked },
    ))
}

/// `connect_with`, plus the connection's socket when it is a single plain
/// socket the caller can wait on (see `Watch`).
pub async fn connect_watched(
    dsn: &str,
    params: &[(&str, &str)],
) -> Result<(Client, Option<Watch>), PortError> {
    let config = build_config(dsn, params)?;
    if let Some((stream, watch)) = open_watched(&config).await {
        let (client, connection) = config
            .connect_raw(stream, tokio_postgres::NoTls)
            .await
            .map_err(|e| PortError(format!("connect: {e}")))?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("connection error: {e}");
            }
        });
        return Ok((client, Some(watch)));
    }
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .map_err(|e| PortError(format!("connect: {e}")))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });
    Ok((client, None))
}

/// Open the scenario's single transaction. Everything the scenario does (DDL, seeding,
/// ops, cleanup) happens inside it, so the WAL the writes generate is fsynced once at
/// COMMIT instead of once per statement.
pub async fn begin(client: &Client) -> Result<(), PortError> {
    client
        .batch_execute("BEGIN")
        .await
        .map_err(|e| PortError(format!("begin: {}", pg_detail(&e))))
}

/// Discard the scenario transaction. The run's writes are scratch (op outputs are already
/// rendered in Rust and the tables were never visible outside this transaction), so rolling
/// back both cleans up and skips the fsync a COMMIT would pay.
pub async fn rollback(client: &Client) -> Result<(), PortError> {
    client
        .batch_execute("ROLLBACK")
        .await
        .map_err(|e| PortError(format!("rollback: {}", pg_detail(&e))))
}

/// Open a savepoint before an op. Inside a transaction a failing statement aborts the
/// *whole* transaction; the savepoint lets us undo just that op.
pub async fn begin_savepoint(client: &Client, i: usize) -> Result<(), PortError> {
    let sql = format!("SAVEPOINT sp{i}");
    client
        .batch_execute(&sql)
        .await
        .map_err(|e| PortError(format!("{sql}: {}", pg_detail(&e))))
}

/// Keep an op's effect. Frees the savepoint, discarding the undo records.
pub async fn release_savepoint(client: &Client, i: usize) -> Result<(), PortError> {
    let sql = format!("RELEASE SAVEPOINT sp{i}");
    client
        .batch_execute(&sql)
        .await
        .map_err(|e| PortError(format!("{sql}: {}", pg_detail(&e))))
}

/// Undo a failed op, restoring the exact pre-op state so the enclosing transaction
/// stays usable. The op's output is an error envelope either way.
pub async fn rollback_savepoint(client: &Client, i: usize) -> Result<(), PortError> {
    let sql = format!("ROLLBACK TO SAVEPOINT sp{i}");
    client
        .batch_execute(&sql)
        .await
        .map_err(|e| PortError(format!("{sql}: {}", pg_detail(&e))))
}

fn pg_type(col: &ColumnSpec) -> String {
    match col.col_type.as_str() {
        "uuid" => "UUID".into(),
        "varchar" => match col.length {
            Some(l) => format!("VARCHAR({l})"),
            None => "VARCHAR".into(),
        },
        "text" => "TEXT".into(),
        "int" => "INTEGER".into(),
        "bool" => "BOOLEAN".into(),
        "float" => "DOUBLE PRECISION".into(),
        "timestamptz" => "TIMESTAMPTZ".into(),
        "timestamp" => "TIMESTAMP".into(),
        "date" => "DATE".into(),
        "time" => "TIME".into(),
        "jsonb" => "JSONB".into(),
        "json" => "JSON".into(),
        "array_text" => "TEXT[]".into(),
        other => other.to_string(),
    }
}

fn ident(s: &str) -> String {
    format!("\"{s}\"")
}

fn create_table_body(t: &crate::scenario::TableSpec) -> String {
    let mut cols = Vec::new();
    for c in &t.columns {
        let mut piece = format!("{} {}", ident(&c.name), pg_type(c));
        if c.pk {
            piece.push_str(" PRIMARY KEY");
        }
        if c.unique {
            piece.push_str(" UNIQUE");
        }
        if !c.nullable && !c.pk {
            piece.push_str(" NOT NULL");
        }
        cols.push(piece);
    }
    for c in &t.columns {
        if let Some(fk) = &c.fk {
            cols.push(format!(
                "FOREIGN KEY ({}) REFERENCES {}({})",
                ident(&c.name),
                ident(&fk.table),
                ident(&fk.column)
            ));
        }
    }
    format!("CREATE TABLE {} ({})", ident(&t.name), cols.join(", "))
}

/// The batch-shared `CREATE TABLE`, for the settled (autocommit) path: it must
/// commit on its own, so it survives every scenario's ROLLBACK and is reused by
/// the next scenario.
pub fn create_table_sql(t: &crate::scenario::TableSpec) -> String {
    create_table_body(t)
}

/// The same DDL rendered `IF NOT EXISTS`, for the folded path: it is prepended to
/// the NEXT preamble, ahead of that preamble's `ROLLBACK;BEGIN`, so it commits with
/// the transaction it rides in and the table stays shared. `IF NOT EXISTS` is what
/// makes it safe against a table the previous scenario already created (a plain
/// CREATE would fail and abort the whole message).
pub fn create_table_shared_sql(t: &crate::scenario::TableSpec) -> String {
    let body = create_table_body(t);
    body.replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
}

/// Create a private, transaction-local schema for this run and put it first on the
/// `search_path`, so the scenario's unqualified table names resolve there.
///
/// This is what makes concurrent runs safe. Every scenario names its tables `dev_sites`,
/// `dev_apps`, ... with no schema qualifier, so two runs that overlap in time fight over the
/// same `public` table names and `CREATE TABLE` fails with "already exists". A per-run schema
/// (named after this process's pid, which is unique among live processes) gives each run its own
/// namespace, so the table names can never collide — and `DROP SCHEMA ... CASCADE` at the end
/// reclaims the whole run in one statement instead of one DROP per table.
pub async fn enter_private_schema(client: &Client, name: &str) -> Result<(), PortError> {
    let sql = format!(
        "CREATE SCHEMA {};\nSET LOCAL search_path TO {}, pg_temp, public",
        ident(name),
        ident(name)
    );
    client
        .batch_execute(&sql)
        .await
        .map_err(|e| PortError(format!("enter schema {name}: {}", pg_detail(&e))))
}

/// Create the batch's private schema OUTSIDE any transaction, so it survives every
/// scenario's ROLLBACK. Called once per batch; the matching `drop_private_schema`
/// reclaims it (and every table ever created in it) in one statement at the end.
pub async fn create_private_schema_once(client: &Client, name: &str) -> Result<(), PortError> {
    client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", ident(name)))
        .await
        .map_err(|e| PortError(format!("create schema {name}: {}", pg_detail(&e))))
}

/// Reclaim the whole batch schema (and every table ever created in it) in one
/// statement. Idempotent; safe to call even if the batch died part way through.
pub async fn drop_private_schema(client: &Client, name: &str) -> Result<(), PortError> {
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", ident(name)))
        .await
        .map_err(|e| PortError(format!("drop schema {name}: {}", pg_detail(&e))))
}

/// Point the whole SESSION at the batch's private schema (not SET LOCAL, which a
/// per-scenario ROLLBACK would undo). Called once per batch; every scenario's
/// unqualified table names then resolve here for the life of the connection.
pub async fn set_session_schema(client: &Client, name: &str) -> Result<(), PortError> {
    client
        .batch_execute(&format!(
            "SET search_path TO {}, pg_temp, public",
            ident(name)
        ))
        .await
        .map_err(|e| PortError(format!("set session schema {name}: {}", pg_detail(&e))))
}


pub async fn create_schema(client: &Client, scenario: &Scenario) -> Result<(), PortError> {
    // Drop first: a crashed previous run must not poison this one.
    drop_schema(client, scenario).await?;
    for t in &scenario.schema.tables {
        let mut cols = Vec::new();
        for c in &t.columns {
            let mut piece = format!("{} {}", ident(&c.name), pg_type(c));
            if c.pk {
                piece.push_str(" PRIMARY KEY");
            }
            if c.unique {
                piece.push_str(" UNIQUE");
            }
            if !c.nullable && !c.pk {
                piece.push_str(" NOT NULL");
            }
            cols.push(piece);
        }
        for c in &t.columns {
            if let Some(fk) = &c.fk {
                cols.push(format!(
                    "FOREIGN KEY ({}) REFERENCES {}({})",
                    ident(&c.name),
                    ident(&fk.table),
                    ident(&fk.column)
                ));
            }
        }
        let ddl = format!("CREATE TABLE {} ({})", ident(&t.name), cols.join(", "));
        client
            .execute(&ddl, &[])
            .await
            .map_err(|e| PortError(format!("create {}: {} | sql: {ddl}", t.name, pg_detail(&e))))?;
    }
    Ok(())
}

pub async fn drop_schema(client: &Client, scenario: &Scenario) -> Result<(), PortError> {
    for t in &scenario.schema.tables {
        let _ = client
            .execute(
                &format!("DROP TABLE IF EXISTS {} CASCADE", ident(&t.name)),
                &[],
            )
            .await;
    }
    Ok(())
}

pub async fn seed(client: &Client, scenario: &Scenario) -> Result<(), PortError> {
    let Some(seed) = &scenario.seed else {
        return Ok(());
    };
    for (table, rows_val) in seed {
        if scenario.table(table).is_none() {
            return Err(PortError(format!("seed table {table} not in schema")));
        }
        let rows = rows_val
            .as_array()
            .ok_or_else(|| PortError(format!("seed {table} rows not an array")))?;
        for row in rows {
            let obj = row
                .as_object()
                .ok_or_else(|| PortError("seed row not an object".into()))?;
            let mut pg_vals: Vec<Pg> = Vec::new();
            let mut placeholders = Vec::new();
            let mut col_names = Vec::new();
            for (i, (cname, v)) in obj.iter().enumerate() {
                let col = scenario
                    .column(table, cname)
                    .ok_or_else(|| PortError(format!("seed column {cname} not in {table}")))?;
                pg_vals.push(to_pg(col, v));
                placeholders.push(typed_ph(i + 1, &col.col_type));
                col_names.push(cname.clone());
            }
            let sql = format!(
                "INSERT INTO {} ({}) VALUES ({})",
                ident(table),
                col_names
                    .iter()
                    .map(|c| ident(c))
                    .collect::<Vec<_>>()
                    .join(", "),
                placeholders.join(", ")
            );
            let params: Vec<&(dyn ToSql + Sync)> =
                pg_vals.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
            client
                .execute(&sql, &params)
                .await
                .map_err(|e| PortError(format!("seed {table}: {} | sql: {sql}", pg_detail(&e))))?;
        }
    }
    Ok(())
}

pub async fn exec_op(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    match op.op.as_str() {
        "select" => op_select(client, scenario, op).await,
        "count" => op_count(client, scenario, op).await,
        "insert" => op_insert(client, scenario, op).await,
        "update" => op_update(client, scenario, op).await,
        "delete" => op_delete(client, scenario, op).await,
        other => Err(OpError::Fatal(PortError(format!("unknown op {other}")))),
    }
}

fn build_where(
    scenario: &Scenario,
    table: &str,
    wheres: &[crate::scenario::WhereClause],
) -> Result<(String, Vec<Pg>, Vec<String>), OpError> {
    let mut col_types: Vec<String> = Vec::new();
    if wheres.is_empty() {
        return Ok((String::new(), Vec::new(), col_types));
    }
    let mut parts = Vec::new();
    let mut params: Vec<Pg> = Vec::new();
    for w in wheres {
        let col = scenario.column(table, &w.column).ok_or_else(|| {
            OpError::Fatal(PortError(format!(
                "where column {} not in {table}",
                w.column
            )))
        })?;
        match w.op.as_str() {
            "=" => {
                parts.push(format!(
                    "{} = {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            "!=" => {
                parts.push(format!(
                    "{} != {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            ">" => {
                parts.push(format!(
                    "{} > {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            ">=" => {
                parts.push(format!(
                    "{} >= {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            "<" => {
                parts.push(format!(
                    "{} < {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            "<=" => {
                parts.push(format!(
                    "{} <= {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            "is_null" => parts.push(format!("{} IS NULL", ident(&w.column))),
            "not_null" => parts.push(format!("{} IS NOT NULL", ident(&w.column))),
            "like" => {
                parts.push(format!(
                    "{} LIKE {}",
                    ident(&w.column),
                    typed_ph(params.len() + 1, &col.col_type)
                ));
                params.push(to_pg(col, w.value.as_ref().unwrap_or(&Value::Null)));
                col_types.push(col.col_type.clone());
            }
            "in" => {
                let arr = w
                    .value
                    .as_ref()
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| OpError::Fatal(PortError("in value not an array".into())))?;
                let mut phs = Vec::new();
                for v in arr {
                    phs.push(typed_ph(params.len() + 1, &col.col_type));
                    params.push(to_pg(col, v));
                    col_types.push(col.col_type.clone());
                }
                parts.push(format!("{} IN ({})", ident(&w.column), phs.join(", ")));
            }
            other => {
                return Err(OpError::Fatal(PortError(format!(
                    "unknown where op {other}"
                ))))
            }
        }
    }
    Ok((format!(" WHERE {}", parts.join(" AND ")), params, col_types))
}

async fn op_select(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    let tspec = scenario
        .table(&op.table)
        .ok_or_else(|| OpError::Fatal(PortError(format!("table {} not in schema", op.table))))?;
    let col_names: Vec<String> = op
        .columns
        .clone()
        .unwrap_or_else(|| tspec.columns.iter().map(|c| c.name.clone()).collect());

    // When eager loading, the oracle selects the full entity (sa.select(model)),
    // so every column is available for the join keys. We do the same: fetch all
    // columns, render only the requested ones.
    let eager = !op.eager.is_empty();
    let fetch_cols: Vec<String> = if eager {
        tspec.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        col_names.clone()
    };

    let select_cols: Vec<String> = fetch_cols.iter().map(|c| ident(c)).collect();
    let mut sql = format!(
        "SELECT {} FROM {} ",
        select_cols.join(", "),
        ident(&op.table)
    );
    let (where_sql, params, col_types) = build_where(scenario, &op.table, &op.r#where)?;
    sql.push_str(&where_sql);
    if !op.order_by.is_empty() {
        let orders: Vec<String> = op
            .order_by
            .iter()
            .map(|o| {
                let dir = if o.dir.as_deref() == Some("desc") {
                    "DESC"
                } else {
                    "ASC"
                };
                format!("{} {dir}", ident(&o.column))
            })
            .collect();
        sql.push_str(&format!(" ORDER BY {}", orders.join(", ")));
    }
    if let Some(l) = op.limit {
        sql.push_str(&format!(" LIMIT {l}"));
    }
    if let Some(o) = op.offset {
        sql.push_str(&format!(" OFFSET {o}"));
    }

    let typed_refs = typed_params(&params, &col_types);
    let rows = client.query_typed(&sql, &typed_refs).await?;

    // Eager relationships, in declaration order (the oracle renders them in the
    // target table's relationship declaration order, not the eager-list order).
    let eager_names: Vec<String> = op.eager.iter().map(|e| e.relationship.clone()).collect();

    let mut results = Vec::new();
    for row in &rows {
        let entity = render_entity(
            client,
            scenario,
            &op.table,
            &col_names,
            &fetch_cols,
            row,
            &eager_names,
        )
        .await?;
        results.push(entity);
    }
    Ok(Value::Array(results))
}

/// Render one row (and its eagerly-loaded relationships) into a JSON object.
/// `col_names` are the columns to render (in order); `fetch_cols` is the actual
/// row layout (all columns when eager, else the same as col_names). Columns are
/// rendered first, then relationships in declaration order.
async fn render_entity(
    client: &Client,
    scenario: &Scenario,
    table: &str,
    col_names: &[String],
    fetch_cols: &[String],
    row: &Row,
    eager_names: &[String],
) -> Result<Value, OpError> {
    let mut m = Map::new();
    for cname in col_names {
        let idx = fetch_cols.iter().position(|c| c == cname).ok_or_else(|| {
            OpError::Fatal(PortError(format!(
                "column {cname} not fetched from {table}"
            )))
        })?;
        let col = scenario
            .column(table, cname)
            .ok_or_else(|| OpError::Fatal(PortError(format!("column {cname} not in {table}"))))?;
        m.insert(cname.clone(), hydrate(col, row, idx)?);
    }
    // Relationships in declaration order.
    if let Some(tspec) = scenario.table(table) {
        for rel in &tspec.relationships {
            if !eager_names.contains(&rel.name) {
                continue;
            }
            let nested =
                fetch_eager(client, scenario, table, row, fetch_cols, rel, eager_names).await?;
            m.insert(rel.name.clone(), nested);
        }
    }
    Ok(Value::Object(m))
}

fn hydrate_err(col: &ColumnSpec, e: tokio_postgres::Error) -> OpError {
    OpError::Fatal(PortError(format!(
        "hydrate {}: {} (type {})",
        col.name,
        pg_detail(&e),
        col.col_type
    )))
}

fn hydrate(col: &ColumnSpec, row: &Row, idx: usize) -> Result<Value, OpError> {
    match col.col_type.as_str() {
        "uuid" => {
            let v: Option<uuid::Uuid> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|u| Value::String(u.to_string()))
                .unwrap_or(Value::Null))
        }
        "int" => {
            // PG INTEGER is int4; tokio-postgres reads it as i32, not i64.
            let v: Option<i32> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|i| json!(i as i64)).unwrap_or(Value::Null))
        }
        "bool" => {
            let v: Option<bool> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|b| json!(b)).unwrap_or(Value::Null))
        }
        "float" => {
            let v: Option<f64> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(
                v.and_then(|f| serde_json::Number::from_f64(f).map(Value::Number))
                    .unwrap_or(Value::Null),
            )
        }
        "jsonb" | "json" => {
            // postgres-types decodes jsonb/json to serde_json::Value. With
            // preserve_order, key order follows the wire: jsonb keys arrive
            // sorted by PG, json keeps insertion order (matching the oracle).
            let v: Option<Value> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.unwrap_or(Value::Null))
        }
        "array_text" => {
            let v: Option<Vec<String>> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(
                v.map(|a| Value::Array(a.into_iter().map(Value::String).collect()))
                    .unwrap_or(Value::Null),
            )
        }
        "timestamptz" => {
            let v: Option<time::OffsetDateTime> =
                row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|t| Value::String(fmt_timestamptz(t)))
                .unwrap_or(Value::Null))
        }
        "timestamp" => {
            let v: Option<time::PrimitiveDateTime> =
                row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|t| Value::String(fmt_timestamp(t)))
                .unwrap_or(Value::Null))
        }
        "date" => {
            let v: Option<time::Date> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|d| {
                Value::String(
                    d.format(&time::format_description::well_known::Iso8601::DATE)
                        .unwrap_or_default(),
                )
            })
            .unwrap_or(Value::Null))
        }
        "time" => {
            let v: Option<time::Time> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(|t| Value::String(fmt_time(t))).unwrap_or(Value::Null))
        }
        _ => {
            let v: Option<String> = row.try_get(idx).map_err(|e| hydrate_err(col, e))?;
            Ok(v.map(Value::String).unwrap_or(Value::Null))
        }
    }
}

fn fmt_timestamptz(t: time::OffsetDateTime) -> String {
    let date_str = t
        .date()
        .format(&time::format_description::well_known::Iso8601::DATE)
        .unwrap_or_default();
    let time = t.time();
    let micros = time.microsecond();
    let mut s = format!(
        "{date_str}T{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    );
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    // Offset: UTC -> 'Z', else +HH:MM.
    let offset = t.offset();
    let mins = offset.whole_minutes() as i32;
    if mins == 0 {
        s.push('Z');
    } else {
        let sign = if mins < 0 { '-' } else { '+' };
        let am = mins.abs();
        s.push_str(&format!("{sign}{:02}:{:02}", am / 60, am % 60));
    }
    s
}

/// Format a naive timestamp (no offset) the way Python's `isoformat` does:
/// `YYYY-MM-DDTHH:MM:SS[.ffffff]`, no offset suffix.
fn fmt_timestamp(t: time::PrimitiveDateTime) -> String {
    let date_str = t
        .date()
        .format(&time::format_description::well_known::Iso8601::DATE)
        .unwrap_or_default();
    let time = t.time();
    let micros = time.microsecond();
    let mut s = format!(
        "{date_str}T{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    );
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    s
}

/// Format a time the way Python's `time.isoformat` does: `HH:MM:SS` always,
/// `.ffffff` only when the microsecond is nonzero (6 digits, trailing zeros
/// kept). PG's TIME has nanosecond resolution; Python truncates to microseconds.
fn fmt_time(t: time::Time) -> String {
    let micros = t.microsecond();
    // PG may return sub-microsecond precision; Python's time has microsecond
    // resolution, so truncate to microseconds (matching what the driver gives
    // Python, which is microseconds).
    let mut s = format!("{:02}:{:02}:{:02}", t.hour(), t.minute(), t.second());
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    s
}

/// Fetch the eager-loaded relationship value for one row.
///
/// - many-to-one (is_list=false): the FK column on THIS table points to target.
///   We fetch the single target row where target.id = this.fk_col.
/// - one-to-many (is_list=true): the FK column on TARGET points to this table.
///   We fetch all target rows where target.fk_col = this.id.
///
/// `fetch_cols` is the local row's column layout (all columns when the root
/// select is eager, so the join key is always present).
fn fetch_eager<'a>(
    client: &'a Client,
    scenario: &'a Scenario,
    table: &'a str,
    row: &'a Row,
    fetch_cols: &'a [String],
    rel: &'a RelationshipSpec,
    eager_names: &'a [String],
) -> futures_util::future::BoxFuture<'a, Result<Value, OpError>> {
    Box::pin(async move {
        let target = &rel.target;
        let tspec = scenario
            .table(target)
            .ok_or_else(|| OpError::Fatal(PortError(format!("target {target} not in schema"))))?;
        // The nested entity renders ALL target columns (the oracle's selectinload
        // hydrates the full object), so the target fetch uses every column.
        let target_cols: Vec<String> = tspec.columns.iter().map(|c| c.name.clone()).collect();

        // Determine the join. For one-to-many, the target's FK points to this table;
        // for many-to-one, this table's FK points to the target.
        let (local_col, remote_col): (String, String) = if rel.is_list() {
            let fk = tspec
                .columns
                .iter()
                .find(|c| c.fk.as_ref().map(|f| f.table == table).unwrap_or(false))
                .ok_or_else(|| {
                    OpError::Fatal(PortError(format!(
                        "one-to-many {table}.{name} has no FK on target",
                        name = rel.name
                    )))
                })?;
            ("id".to_string(), fk.name.clone())
        } else {
            let this_tspec = scenario
                .table(table)
                .ok_or_else(|| OpError::Fatal(PortError(format!("table {table} not in schema"))))?;
            let fk = this_tspec
                .columns
                .iter()
                .find(|c| c.fk.as_ref().map(|f| f.table == *target).unwrap_or(false))
                .ok_or_else(|| {
                    OpError::Fatal(PortError(format!(
                        "many-to-one {table}.{name} has no FK to target",
                        name = rel.name
                    )))
                })?;
            (fk.name.clone(), "id".to_string())
        };

        // Get the local key value from this row (the key column is in fetch_cols).
        let local_idx = fetch_cols
            .iter()
            .position(|c| c == &local_col)
            .ok_or_else(|| {
                OpError::Fatal(PortError(format!("local column {local_col} not in select")))
            })?;
        let local_col_spec = scenario.column(table, &local_col).ok_or_else(|| {
            OpError::Fatal(PortError(format!("local column {local_col} not in schema")))
        })?;
        let local_key = hydrate(local_col_spec, row, local_idx)?;
        if local_key.is_null() {
            return Ok(Value::Null);
        }

        let select_cols: Vec<String> = target_cols.iter().map(|c| ident(c)).collect();
        let sql = format!(
            "SELECT {} FROM {} WHERE {} = {}",
            select_cols.join(", "),
            ident(target),
            ident(&remote_col),
            typed_ph(1, &local_col_spec.col_type)
        );
        let key_pg = to_pg(local_col_spec, &local_key);
        let key_ref: &(dyn ToSql + Sync) = &key_pg;
        let typed_refs = vec![(key_ref, pg_type_oid(&local_col_spec.col_type))];
        let rows = client.query_typed(&sql, &typed_refs).await?;

        if rel.is_list() {
            let mut arr = Vec::new();
            for r in &rows {
                arr.push(
                    render_entity(
                        client,
                        scenario,
                        target,
                        &target_cols,
                        &target_cols,
                        r,
                        eager_names,
                    )
                    .await?,
                );
            }
            Ok(Value::Array(arr))
        } else {
            match rows.first() {
                Some(r) => Ok(render_entity(
                    client,
                    scenario,
                    target,
                    &target_cols,
                    &target_cols,
                    r,
                    eager_names,
                )
                .await?),
                None => Ok(Value::Null),
            }
        }
    })
}

async fn op_count(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    let (where_sql, params, col_types) = build_where(scenario, &op.table, &op.r#where)?;
    let sql = format!("SELECT COUNT(*) FROM {}{}", ident(&op.table), where_sql);
    let typed_refs = typed_params(&params, &col_types);
    let row = client.query_typed_one(&sql, &typed_refs).await?;
    let count: i64 = row.get(0);
    Ok(json!({"count": count}))
}

async fn op_insert(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    let rows = op
        .rows
        .as_ref()
        .ok_or_else(|| OpError::Fatal(PortError("insert without rows".into())))?;
    let tspec = scenario
        .table(&op.table)
        .ok_or_else(|| OpError::Fatal(PortError(format!("table {} not in schema", op.table))))?;
    // The oracle renders the full hydrated row (all columns) when `returning` is
    // absent, so we always use RETURNING — defaulting to every column.
    let returning: Vec<String> = match &op.returning {
        Some(r) if !r.is_empty() => r.clone(),
        _ => tspec.columns.iter().map(|c| c.name.clone()).collect(),
    };
    let mut results = Vec::new();
    for row in rows {
        let obj = row
            .as_object()
            .ok_or_else(|| OpError::Fatal(PortError("insert row not an object".into())))?;
        let mut pg_vals: Vec<Pg> = Vec::new();
        let mut placeholders = Vec::new();
        let mut col_names = Vec::new();
        let mut col_types: Vec<String> = Vec::new();
        for (i, (cname, v)) in obj.iter().enumerate() {
            let col = scenario.column(&op.table, cname).ok_or_else(|| {
                OpError::Fatal(PortError(format!(
                    "insert column {cname} not in {}",
                    op.table
                )))
            })?;
            pg_vals.push(to_pg(col, v));
            placeholders.push(typed_ph(i + 1, &col.col_type));
            col_names.push(cname.clone());
            col_types.push(col.col_type.clone());
        }
        let ret_cols: Vec<String> = returning.iter().map(|c| ident(c)).collect();
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({}) RETURNING {}",
            ident(&op.table),
            col_names
                .iter()
                .map(|c| ident(c))
                .collect::<Vec<_>>()
                .join(", "),
            placeholders.join(", "),
            ret_cols.join(", ")
        );
        let typed_refs = typed_params(&pg_vals, &col_types);
        let ret_row = client.query_typed_one(&sql, &typed_refs).await?;
        let mut m = Map::new();
        for (i, cname) in returning.iter().enumerate() {
            let col = scenario.column(&op.table, cname).ok_or_else(|| {
                OpError::Fatal(PortError(format!(
                    "returning column {cname} not in {}",
                    op.table
                )))
            })?;
            m.insert(cname.clone(), hydrate(col, &ret_row, i)?);
        }
        results.push(Value::Object(m));
    }
    Ok(Value::Array(results))
}

async fn op_update(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    let values = op
        .values
        .as_ref()
        .ok_or_else(|| OpError::Fatal(PortError("update without values".into())))?;
    let vals_obj = values
        .as_object()
        .ok_or_else(|| OpError::Fatal(PortError("update values not an object".into())))?;
    let tspec = scenario
        .table(&op.table)
        .ok_or_else(|| OpError::Fatal(PortError(format!("table {} not in schema", op.table))))?;
    // The oracle renders the full hydrated row (all columns) when `returning` is
    // absent, so we always use RETURNING — defaulting to every column.
    let returning: Vec<String> = match &op.returning {
        Some(r) if !r.is_empty() => r.clone(),
        _ => tspec.columns.iter().map(|c| c.name.clone()).collect(),
    };
    let (where_sql, where_params, mut col_types) = build_where(scenario, &op.table, &op.r#where)?;
    let mut pg_vals: Vec<Pg> = where_params;
    let mut set_parts = Vec::new();
    for (cname, v) in vals_obj.iter() {
        let col = scenario.column(&op.table, cname).ok_or_else(|| {
            OpError::Fatal(PortError(format!(
                "update column {cname} not in {}",
                op.table
            )))
        })?;
        set_parts.push(format!(
            "{} = {}",
            ident(cname),
            typed_ph(pg_vals.len() + 1, &col.col_type)
        ));
        pg_vals.push(to_pg(col, v));
        col_types.push(col.col_type.clone());
    }
    let ret_cols: Vec<String> = returning.iter().map(|c| ident(c)).collect();
    let sql = format!(
        "UPDATE {} SET {}{} RETURNING {}",
        ident(&op.table),
        set_parts.join(", "),
        where_sql,
        ret_cols.join(", ")
    );
    let typed_refs = typed_params(&pg_vals, &col_types);
    let rows = client.query_typed(&sql, &typed_refs).await?;
    let mut results = Vec::new();
    for row in &rows {
        let mut m = Map::new();
        for (i, cname) in returning.iter().enumerate() {
            let col = scenario.column(&op.table, cname).ok_or_else(|| {
                OpError::Fatal(PortError(format!(
                    "returning column {cname} not in {}",
                    op.table
                )))
            })?;
            m.insert(cname.clone(), hydrate(col, row, i)?);
        }
        results.push(Value::Object(m));
    }
    Ok(Value::Array(results))
}

async fn op_delete(client: &Client, scenario: &Scenario, op: &Op) -> Result<Value, OpError> {
    let (where_sql, params, col_types) = build_where(scenario, &op.table, &op.r#where)?;
    let count_sql = format!("SELECT COUNT(*) FROM {}{}", ident(&op.table), where_sql);
    let typed_refs = typed_params(&params, &col_types);
    let count_row = client.query_typed_one(&count_sql, &typed_refs).await?;
    let count: i64 = count_row.get(0);
    let del_sql = format!("DELETE FROM {}{}", ident(&op.table), where_sql);
    client.execute_typed(&del_sql, &typed_refs).await?;
    Ok(json!({"deleted": count}))
}

/// The NUMERIC wire form of a plain decimal (`[+-]digits[.digits]`, nothing else)
/// without an allocation: what `numeric_text_to_sql` writes for it. False, and
/// nothing written, for any other text.
fn numeric_plain_to_sql(s: &str, out: &mut bytes::BytesMut) -> bool {
    let b = s.as_bytes();
    let (negative, digits) = match b.first() {
        Some(b'-') => (true, &b[1..]),
        Some(b'+') => (false, &b[1..]),
        _ => (false, b),
    };
    if digits.len() > MAX_NUMERIC_DIGITS + 1 {
        return false;
    }
    let mut dot = None;
    for (i, &c) in digits.iter().enumerate() {
        if c == b'.' {
            if dot.is_some() {
                return false;
            }
            dot = Some(i);
        } else if !c.is_ascii_digit() {
            return false;
        }
    }
    let (int_part, frac_part) = match dot {
        Some(at) => (&digits[..at], &digits[at + 1..]),
        None => (digits, &digits[..0]),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return false;
    }
    let mut groups: smallvec::SmallVec<[u16; 16]> = smallvec::SmallVec::new();
    let mut end = int_part.len();
    while end > 0 {
        let start = end.saturating_sub(4);
        let value = int_part[start..end]
            .iter()
            .fold(0u32, |acc, &c| acc * 10 + u32::from(c - b'0'));
        groups.push(value as u16);
        end = start;
    }
    groups.reverse();
    let zeros = groups.iter().take_while(|&&g| g == 0).count();
    groups.drain(..zeros);
    let weight = if groups.is_empty() {
        if frac_part.is_empty() {
            0
        } else {
            -1
        }
    } else {
        groups.len() as i16 - 1
    };
    for chunk in frac_part.chunks(4) {
        let mut value = chunk.iter().fold(0u32, |acc, &c| acc * 10 + u32::from(c - b'0'));
        for _ in chunk.len()..4 {
            value *= 10;
        }
        groups.push(value as u16);
    }
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    out.put_i16(if negative { 0x4000 } else { 0 });
    out.put_i16(frac_part.len() as i16);
    for g in &groups {
        out.put_i16(*g as i16);
    }
    true
}

/// The NUMERIC wire form of the integer `magnitude` (negated when `negative`).
pub fn numeric_u64_groups(negative: bool, mut magnitude: u64, out: &mut bytes::BytesMut) {
    let mut groups: smallvec::SmallVec<[u16; 6]> = smallvec::SmallVec::new();
    while magnitude > 0 {
        groups.push((magnitude % 10_000) as u16);
        magnitude /= 10_000;
    }
    groups.reverse();
    out.put_i16(groups.len() as i16);
    out.put_i16(groups.len().saturating_sub(1) as i16);
    out.put_i16(if negative { 0x4000 } else { 0 });
    out.put_i16(0);
    for g in &groups {
        out.put_i16(*g as i16);
    }
}

/// The digits the NUMERIC binary form can carry: the server's `numeric_recv` takes at most
/// 3000 base-10000 digits (NUMERIC_MAX_PRECISION + NUMERIC_MAX_RESULT_SCALE).
const MAX_NUMERIC_DIGITS: usize = 12_000;

/// Larger exponents are refused before they are expanded (the expansion would be
/// allocated as zeros before the digit limit could refuse it).
const MAX_NUMERIC_EXPONENT: i64 = 20_000;

/// Encode a decimal string into the PostgreSQL NUMERIC binary wire format:
/// `ndigits:i16, weight:i16, sign:i16, dscale:i16, digits:u16[ndigits]` (base
/// 10000, sign 0x0000 pos / 0x4000 neg). This is the inverse of the server's
/// `numeric_out` (which `numeric_to_text` decodes), and what a NUMERIC column
/// bound from a JSON string needs — the text encoding the driver writes is
/// rejected ("invalid sign in external numeric value"). Text that is no number
/// (and one too large for the binary form) is an error, never a value.
pub fn numeric_text_to_sql(
    s: &str,
    out: &mut bytes::BytesMut,
) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
    if numeric_plain_to_sql(s, out) {
        return Ok(IsNull::No);
    }
    // NaN and the infinities are a numeric of no digits and a special sign word.
    let special = match s.trim().to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => Some(0xc000u16),
        "infinity" | "+infinity" | "inf" | "+inf" => Some(0xd000),
        "-infinity" | "-inf" => Some(0xf000),
        _ => None,
    };
    if let Some(sign) = special {
        out.put_i16(0);
        out.put_i16(0);
        out.put_u16(sign);
        out.put_i16(0);
        return Ok(IsNull::No);
    }
    // Surrounding whitespace is accepted, as the server's `numeric_in` does.
    let s = s.trim();
    // The sign is split off first: `expand_exponent` counts every character of
    // the mantissa as a digit, so a leading '-' would shift the decimal point
    // ("-1E-8" -> "0.000000-1").
    let (negative, unsigned) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(pos) => (&unsigned[..pos], Some(&unsigned[pos + 1..])),
        None => (unsigned, None),
    };
    // Digits with at most one point and at least one digit: anything else (and a
    // byte that is no digit would be read as one by the group arithmetic below) is
    // the server's "invalid input syntax for type numeric", not a value.
    let all_digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    let (mantissa_int, mantissa_frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !all_digits(mantissa_int)
        || !all_digits(mantissa_frac)
        || (mantissa_int.is_empty() && mantissa_frac.is_empty())
    {
        return Err("invalid input syntax for type numeric".into());
    }
    // Expand exponent notation ("1e10" -> "10000000000") before parsing digits:
    // 'e' is not a digit, and reading it as one corrupts the value. The exponent is
    // bounded before anything is allocated: the binary form holds at most 12000 digits.
    let expanded = match exponent {
        Some(text) => {
            let (sign, magnitude) = match text.strip_prefix('-') {
                Some(rest) => (-1i64, rest),
                None => (1i64, text.strip_prefix('+').unwrap_or(text)),
            };
            if magnitude.is_empty() || !all_digits(magnitude) {
                return Err("invalid input syntax for type numeric".into());
            }
            let exp = magnitude
                .trim_start_matches('0')
                .parse::<i64>()
                .unwrap_or(if magnitude.trim_start_matches('0').is_empty() { 0 } else { i64::MAX })
                .saturating_mul(sign);
            if exp.abs() > MAX_NUMERIC_EXPONENT {
                return Err("value overflows numeric format".into());
            }
            expand_exponent(mantissa, exp as i32)
        }
        None => unsigned.to_string(),
    };
    if expanded.len() > MAX_NUMERIC_DIGITS + 1 {
        return Err("value overflows numeric format".into());
    }
    let digits = expanded.as_str();
    let (int_part, frac_part) = match digits.find('.') {
        // split_at(pos) keeps the '.' in the LEFT part ("123." / ".45"), which
        // makes the digit parse read '.' as a digit and dscale count it. Skip
        // the separator: int "123", frac "45".
        Some(pos) => (&digits[..pos], &digits[pos + 1..]),
        None => (digits, ""),
    };
    // Base-10000 digit groups of the integer part, from the right.
    let mut groups: Vec<u16> = Vec::new();
    let int_bytes = int_part.as_bytes();
    let mut end = int_bytes.len();
    while end > 0 {
        let start = end.saturating_sub(4);
        let chunk = &int_bytes[start..end];
        let val: u32 = chunk.iter().fold(0, |acc, &b| acc * 10 + (b - b'0') as u32);
        groups.push(val as u16);
        end = start;
    }
    groups.reverse();
    // Drop leading zero groups (0 -> no groups, weight 0).
    while groups.first() == Some(&0) {
        groups.remove(0);
    }
    let weight = if groups.is_empty() {
        // No integer digits: the fractional part sets the weight.
        if frac_part.is_empty() {
            0
        } else {
            -1
        }
    } else {
        groups.len() as i16 - 1
    };
    // Fractional part in groups of 4, padded on the right.
    let frac_bytes = frac_part.as_bytes();
    let mut fstart = 0;
    while fstart < frac_bytes.len() {
        let fend = (fstart + 4).min(frac_bytes.len());
        let chunk = &frac_bytes[fstart..fend];
        let mut val: u32 = 0;
        for &b in chunk {
            val = val * 10 + (b - b'0') as u32;
        }
        // Pad the last group with zeros to four digits.
        for _ in chunk.len()..4 {
            val *= 10;
        }
        groups.push(val as u16);
        fstart = fend;
    }
    // Wire layout: ndigits:i16, weight:i16, sign:i16, dscale:i16, digits:u16[n].
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    if negative {
        out.put_i16(0x4000);
    } else {
        out.put_i16(0x0000);
    }
    out.put_i16(frac_part.len() as i16);
    for g in &groups {
        out.put_i16(*g as i16);
    }
    Ok(IsNull::No)
}

/// Encode an i64 into the NUMERIC binary wire format.
pub fn numeric_i64_to_sql(
    v: i64,
    out: &mut bytes::BytesMut,
) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
    numeric_u64_groups(v < 0, v.unsigned_abs(), out);
    Ok(IsNull::No)
}

/// Encode an f64 into the NUMERIC binary wire format, using its decimal text.
pub fn numeric_f64_to_sql(
    v: f64,
    out: &mut bytes::BytesMut,
) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
    if !v.is_finite() {
        return Err("NUMERIC does not accept non-finite floats".into());
    }
    let s = format!("{v}");
    numeric_text_to_sql(&s, out)
}

/// Expand "1.5e3" / "2E-2" into plain decimal text. A positive exponent shifts
/// the decimal point right (padding with zeros); a negative one shifts left.
pub fn expand_exponent(mant: &str, exp: i32) -> String {
    let (int_part, frac_part) = match mant.find('.') {
        Some(pos) => (&mant[..pos], &mant[pos + 1..]),
        None => (mant, ""),
    };
    let all: String = int_part.chars().chain(frac_part.chars()).collect();
    // Position of the decimal point within `all`, in digits.
    let point = int_part.chars().count() as i32 + exp;
    if point >= 0 {
        if point as usize >= all.len() {
            // Point beyond the digits: the value is all digits followed by
            // (point - len) zeros, no decimal point ("1e10" -> "10000000000").
            let pad = point as usize - all.len();
            return format!("{}{}", all, "0".repeat(pad));
        }
        let mut out = String::new();
        for (i, c) in all.chars().enumerate() {
            if i as i32 == point {
                out.push('.');
            }
            out.push(c);
        }
        out
    } else {
        // Negative point: "0." then zeros then the digits.
        let pad = (-point) as usize;
        format!("0.{}{}", "0".repeat(pad), all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_search_path_cannot_add_startup_options() {
        // the server splits `options` at white space and reads a backslash as an escape: a value with a space
        // would otherwise start a `-c` option of its own
        let config = build_config("host=localhost", &[("search_path", "a b\\c\td -c role=x")]).unwrap();
        assert_eq!(config.get_options(), Some("-csearch_path=a\\ b\\\\c\\\td\\ -c\\ role=x"));
        let plain = build_config("host=localhost", &[("search_path", "\"$user\", public")]).unwrap();
        assert_eq!(plain.get_options(), Some("-csearch_path=\"$user\",\\ public"));
        // options the DSN carries are kept: a search_path is added to them, it does not replace them
        let kept = build_config(
            "host=localhost options='-c default_transaction_read_only=on'",
            &[("search_path", "x")],
        )
        .unwrap();
        assert_eq!(kept.get_options(), Some("-c default_transaction_read_only=on -csearch_path=x"));
    }

    /// Decode the NUMERIC wire bytes `numeric_text_to_sql` produced, so the test
    /// checks the value PG will read, not just the byte layout.
    fn decode_numeric(s: &str) -> (i16, i16, u16, u16, Vec<u16>) {
        let mut buf = bytes::BytesMut::new();
        numeric_text_to_sql(s, &mut buf).unwrap();
        let raw = buf.as_ref();
        let ndigits = i16::from_be_bytes([raw[0], raw[1]]);
        let weight = i16::from_be_bytes([raw[2], raw[3]]);
        let sign = u16::from_be_bytes([raw[4], raw[5]]);
        let dscale = u16::from_be_bytes([raw[6], raw[7]]);
        let digits: Vec<u16> = (0..ndigits)
            .map(|i| u16::from_be_bytes([raw[8 + 2 * i as usize], raw[9 + 2 * i as usize]]))
            .collect();
        (ndigits, weight, sign, dscale, digits)
    }

    #[test]
    fn numeric_integers() {
        // 0 -> ndigits 0, weight 0 (PG stores an empty digit array).
        let (n, w, sign, dscale, digits) = decode_numeric("0");
        assert_eq!((n, w, sign, dscale, digits.len()), (0, 0, 0x0000, 0, 0));
        // 7 -> one digit group, weight 0.
        let (n, w, sign, dscale, digits) = decode_numeric("7");
        assert_eq!((n, w, sign, dscale, digits), (1, 0, 0x0000, 0, vec![7]));
        // 1000000 -> groups [100, 0] -> [100] after leading-zero drop? No:
        // "1000000" = 1,000,000 -> groups from the right: [0000, 0100] ->
        // reversed [0100, 0000] -> leading group 100 kept, trailing 0 kept
        // (only LEADING zeros drop): [100, 0], weight 1.
        let (_, w, _, _, digits) = decode_numeric("1000000");
        assert_eq!(w, 1);
        assert_eq!(digits, vec![100, 0]);
    }

    #[test]
    fn numeric_fractions() {
        // 123.45 -> [123, 4500], weight 0, dscale 2 (the separator is not a digit).
        let (n, w, sign, dscale, digits) = decode_numeric("123.45");
        assert_eq!(
            (n, w, sign, dscale, digits),
            (2, 0, 0x0000, 2, vec![123, 4500])
        );
        // -0.5 -> weight -1 (no integer digits), one group [5000], dscale 1.
        let (n, w, sign, dscale, digits) = decode_numeric("-0.5");
        assert_eq!((n, w, sign, dscale, digits), (1, -1, 0x4000, 1, vec![5000]));
        // 0.00000033 -> weight -1, groups [0, 33] (the first frac group "0000"
        // is zero, the second "0033" is 33), dscale 8.
        let (_, w, _, dscale, digits) = decode_numeric("0.00000033");
        assert_eq!(w, -1);
        assert_eq!(dscale, 8);
        assert_eq!(digits, vec![0, 33]);
    }

    #[test]
    fn numeric_exponent() {
        // 1e10 -> "10000000000": 11 digits, groups from the right:
        // [0000, 0000, 0100] -> reversed [100, 0, 0] -> weight 2.
        let (n, w, _, dscale, digits) = decode_numeric("1e10");
        assert_eq!((n, w, dscale, digits), (3, 2, 0, vec![100, 0, 0]));
        // 1.5e-2 -> "0.015": weight -1, one group [150] (0150 = 0.0150), dscale 3.
        let (n, w, _, dscale, digits) = decode_numeric("1.5e-2");
        assert_eq!((n, w, dscale, digits), (1, -1, 3, vec![150]));
    }

    #[test]
    fn numeric_negative_exponent_matches_the_positive_value() {
        // The sign must not count as a digit when the exponent is expanded.
        for text in ["1E-8", "1.5e-2", "1.5E+10", "123E+2", "0E-8", "1.25E-130"] {
            let (n, w, sign, dscale, digits) = decode_numeric(text);
            let (nn, nw, nsign, ndscale, ndigits) = decode_numeric(&format!("-{text}"));
            assert_eq!((n, w, dscale, &digits), (nn, nw, ndscale, &ndigits), "{text}");
            assert_eq!((sign, nsign), (0x0000, 0x4000), "{text}");
        }
    }

    #[test]
    fn numeric_nan_and_infinities_have_no_digits() {
        for (text, sign) in [("NaN", 0xc000), ("nan", 0xc000), ("Infinity", 0xd000), ("-Infinity", 0xf000), ("inf", 0xd000)] {
            assert_eq!(decode_numeric(text), (0, 0, sign, 0, vec![]), "{text}");
        }
    }

    #[test]
    fn float_text_parameters_bind_as_binary_floats() {
        let bind = |text: &str, ty: &Type| {
            let mut out = bytes::BytesMut::new();
            Pg::Text(text.to_string()).to_sql(ty, &mut out).map(|_| out.to_vec())
        };
        assert_eq!(bind("1.5", &Type::FLOAT8).unwrap(), 1.5f64.to_be_bytes());
        assert_eq!(bind(" 2 ", &Type::FLOAT4).unwrap(), 2.0f32.to_be_bytes());
        assert!(f64::from_be_bytes(bind("NaN", &Type::FLOAT8).unwrap().try_into().unwrap()).is_nan());
        assert_eq!(f32::from_be_bytes(bind("-Infinity", &Type::FLOAT4).unwrap().try_into().unwrap()), f32::NEG_INFINITY);
        assert!(bind("1e999", &Type::FLOAT8).is_err());
        assert!(bind("1e300", &Type::FLOAT4).is_err());
        assert!(bind("one", &Type::FLOAT8).is_err());
    }

    #[test]
    fn expand_exponent_cases() {
        assert_eq!(expand_exponent("1", 10), "10000000000");
        assert_eq!(expand_exponent("1.5", 3), "1500");
        assert_eq!(expand_exponent("1.5", -2), "0.015");
        assert_eq!(expand_exponent("0.00000033", 0), "0.00000033");
        assert_eq!(expand_exponent("123", 0), "123");
    }

    #[test]
    fn pg_int_width_selection() {
        // The width bug: i32::to_sql writes 4 bytes for any target type, so the
        // Pg::Int arm must convert to the declared width's own Rust type.
        let i = 7i64;
        let mut out = bytes::BytesMut::new();
        Pg::Int(i).to_sql(&Type::INT2, &mut out).unwrap();
        assert_eq!(out.as_ref(), &[0, 7], "INT2 must bind as 2 bytes");
        out.clear();
        Pg::Int(i).to_sql(&Type::INT4, &mut out).unwrap();
        assert_eq!(out.as_ref(), &[0, 0, 0, 7], "INT4 must bind as 4 bytes");
        out.clear();
        Pg::Int(i).to_sql(&Type::INT8, &mut out).unwrap();
        assert_eq!(
            out.as_ref(),
            &[0, 0, 0, 0, 0, 0, 0, 7],
            "INT8 must bind as 8 bytes"
        );
        // Out of range for the declared width is an error, not a silent wrap.
        let mut out = bytes::BytesMut::new();
        assert!(Pg::Int(40000).to_sql(&Type::INT2, &mut out).is_err());
    }

    #[test]
    fn an_integer_below_int8_is_refused_not_stored_as_the_minimum() {
        for literal in ["-9223372036854775809", "-9223372036854776808"] {
            let n: serde_json::Value = serde_json::from_str(literal).unwrap();
            let mut out = bytes::BytesMut::new();
            assert!(
                json_to_pg_typed(&n, Some(&Type::INT8))
                    .to_sql(&Type::INT8, &mut out)
                    .is_err(),
                "{literal} must not bind"
            );
        }
        // int8's own minimum is an integer literal and still binds, exactly.
        let min: serde_json::Value = serde_json::from_str("-9223372036854775808").unwrap();
        let mut out = bytes::BytesMut::new();
        json_to_pg_typed(&min, Some(&Type::INT8))
            .to_sql(&Type::INT8, &mut out)
            .unwrap();
        assert_eq!(out.as_ref(), &i64::MIN.to_be_bytes());
    }

    #[test]
    fn typed_uuid_parse() {
        // A JSON string bound to a declared UUID column must parse into Uuid.
        let v = json_to_pg_typed(
            &serde_json::json!("11111111-1111-1111-1111-111111111111"),
            Some(&Type::UUID),
        );
        assert!(matches!(v.value, Pg::Uuid(_)));
        // Without a declared type it stays Text.
        let v = json_to_pg_typed(
            &serde_json::json!("11111111-1111-1111-1111-111111111111"),
            None,
        );
        assert!(matches!(v.value, Pg::Text(_)));
    }
}

#[cfg(test)]
mod interval_wire_tests {
    use super::*;
    use bytes::BufMut;
    use tokio_postgres::types::ToSql;

    #[test]
    fn interval_binary_layout() {
        // 1 day 02:03:04 -> us=7384000000, day=1, month=0
        let mut buf = bytes::BytesMut::new();
        Pg::Interval(7_384_000_000, 1, 0)
            .to_sql(&Type::INTERVAL, &mut buf)
            .unwrap();
        let raw = buf.as_ref();
        assert_eq!(raw.len(), 16);
        assert_eq!(i64::from_be_bytes([raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7]]), 7_384_000_000);
        assert_eq!(i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]), 1);
        assert_eq!(i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]), 0);
    }

    #[test]
    fn interval_array_encodes() {
        // An interval[] of one element: a 20-byte array header (ndims, flags,
        // element oid, one dimension, lower bound), then the element's 4-byte
        // length and its 16-byte binary body.
        let mut buf = bytes::BytesMut::new();
        let arr = vec![Pg::Interval(3_600_000_000, 0, 0)];
        arr.to_sql(&Type::INTERVAL_ARRAY, &mut buf).unwrap();
        let raw = buf.as_ref();
        assert_eq!(raw.len(), 20 + 4 + 16, "got {} bytes: {:?}", raw.len(), raw);
        // element oid at offset 8 = 1186 (INTERVAL)
        assert_eq!(u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]), 1186);
        // one dimension, lower bound 1
        assert_eq!(i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]), 1);
        assert_eq!(i32::from_be_bytes([raw[16], raw[17], raw[18], raw[19]]), 1);
        // element length 16 at offset 20
        assert_eq!(i32::from_be_bytes([raw[20], raw[21], raw[22], raw[23]]), 16);
        // the body: 1 hour = 3600000000 us, 0 days, 0 months
        assert_eq!(i64::from_be_bytes([raw[24], raw[25], raw[26], raw[27], raw[28], raw[29], raw[30], raw[31]]), 3_600_000_000);
    }
}

#[cfg(test)]
mod bind_tests {
    use super::*;
    use bytes::BufMut;
    use serde_json::json;
    use tokio_postgres::types::ToSql;

    #[test]
    fn hex_decode_roundtrips() {
        assert_eq!(hex_decode("68656c6c6f").unwrap(), b"hello".to_vec());
        assert_eq!(hex_decode("").unwrap(), Vec::<u8>::new());
        assert_eq!(hex_decode("00ff").unwrap(), vec![0x00, 0xff]);
        // odd length and non-hex are rejected (the caller binds the text).
        assert!(hex_decode("abc").is_none());
        assert!(hex_decode("zz").is_none());
    }

    #[test]
    fn bytea_binds_as_bytes_not_text() {
        // A BYTEA column bound from its hex text must store the bytes, not the
        // hex string's characters: 5 bytes for "hello", not 10.
        let typed = json_to_pg_typed(&json!("68656c6c6f"), Some(&Type::BYTEA));
        let mut buf = bytes::BytesMut::new();
        typed.to_sql(&Type::BYTEA, &mut buf).unwrap();
        // bytea's binary form is the raw bytes (bytea_to_sql writes no
        // length prefix): 5 bytes for "hello", not the 10 of its hex text.
        let raw = buf.as_ref();
        assert_eq!(raw.len(), 5);
        assert_eq!(raw, b"hello");
    }

    #[test]
    fn float4_binds_four_bytes() {
        // A FLOAT4 column must bind 4 bytes, not the 8 f64 would write.
        let typed = json_to_pg_typed(&json!(1.5f64), Some(&Type::FLOAT4));
        let mut buf = bytes::BytesMut::new();
        typed.to_sql(&Type::FLOAT4, &mut buf).unwrap();
        assert_eq!(buf.as_ref().len(), 4);
        assert_eq!(f32::from_be_bytes([buf.as_ref()[0], buf.as_ref()[1], buf.as_ref()[2], buf.as_ref()[3]]), 1.5);
    }

    #[test]
    fn interval_binds_sixteen_bytes() {
        // An INTERVAL column bound from an ISO-8601 duration must bind the
        // 16-byte binary form: 1 day 02:03:04 -> us=7384000000, day=1, month=0.
        let typed = json_to_pg_typed(&json!("P1DT2H3M4S"), Some(&Type::INTERVAL));
        let mut buf = bytes::BytesMut::new();
        typed.to_sql(&Type::INTERVAL, &mut buf).unwrap();
        let raw = buf.as_ref();
        assert_eq!(raw.len(), 16);
        assert_eq!(i64::from_be_bytes([raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7]]), 7_384_000_000);
        assert_eq!(i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]), 1);
        assert_eq!(i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]), 0);
    }

    #[derive(Debug, PartialEq)]
    enum Fmt {
        Text,
        Binary,
    }

    fn wire(value: &serde_json::Value, declared: &Type) -> (Fmt, Vec<u8>) {
        let typed = json_to_pg_typed(value, Some(declared));
        let mut buf = bytes::BytesMut::new();
        typed.to_sql(declared, &mut buf).unwrap();
        let format = match typed.encode_format(declared) {
            tokio_postgres::types::Format::Text => Fmt::Text,
            tokio_postgres::types::Format::Binary => Fmt::Binary,
        };
        (format, buf.to_vec())
    }

    #[test]
    fn types_without_a_binary_codec_bind_their_text() {
        for ty in [Type::INET, Type::CIDR, Type::MACADDR, Type::MONEY, Type::BIT, Type::TS_VECTOR, Type::JSONPATH, Type::CHAR, Type::TIMETZ] {
            assert_eq!(wire(&json!("1.5"), &ty), (Fmt::Text, b"1.5".to_vec()), "{ty}");
        }
        assert_eq!(wire(&json!(12), &Type::MONEY), (Fmt::Text, b"12".to_vec()));
        assert_eq!(wire(&json!(true), &Type::INT4_RANGE), (Fmt::Text, b"true".to_vec()));
        assert_eq!(wire(&json!({"a": 1}), &Type::INET), (Fmt::Text, br#"{"a":1}"#.to_vec()));
    }

    #[test]
    fn binary_typed_binds_stay_binary() {
        assert_eq!(wire(&json!(7), &Type::INT4), (Fmt::Binary, 7i32.to_be_bytes().to_vec()));
        assert_eq!(wire(&json!("hello"), &Type::TEXT).0, Fmt::Binary);
        assert_eq!(wire(&json!("1.5"), &Type::NUMERIC).0, Fmt::Binary);
        assert_eq!(wire(&json!("11111111-1111-1111-1111-111111111111"), &Type::UUID).1.len(), 16);
        assert_eq!(wire(&json!("2020-01-02"), &Type::DATE).0, Fmt::Binary);
        assert_eq!(wire(&json!({"a": 1}), &Type::JSONB).1[0], 1);
        assert_eq!(wire(&json!([1, 2]), &Type::INT4_ARRAY).0, Fmt::Binary);
        assert_eq!(wire(&json!(true), &Type::BOOL), (Fmt::Binary, vec![1]));
    }

    #[test]
    fn strings_the_engine_cannot_parse_are_left_to_the_server() {
        for ty in [Type::UUID, Type::DATE, Type::TIMESTAMPTZ, Type::INTERVAL, Type::JSONB] {
            assert_eq!(wire(&json!("not a value"), &ty), (Fmt::Text, b"not a value".to_vec()), "{ty}");
        }
    }

    #[test]
    fn json_text_is_sent_verbatim() {
        assert_eq!(
            wire(&json!("{\"a\":   [1, 2]}"), &Type::JSON),
            (Fmt::Text, b"{\"a\":   [1, 2]}".to_vec())
        );
        assert_eq!(wire(&json!(5), &Type::JSONB).1, vec![1, b'5']);
    }

    #[test]
    fn arrays_without_a_flat_binary_form_bind_as_a_literal() {
        assert_eq!(wire(&json!([[1, 2], [3, 4]]), &Type::INT4_ARRAY), (Fmt::Text, b"{{1,2},{3,4}}".to_vec()));
        assert_eq!(
            wire(&json!(["a", null, "NULL", "x y"]), &Type::INET_ARRAY),
            (Fmt::Text, br#"{a,NULL,"NULL","x y"}"#.to_vec())
        );
        assert_eq!(wire(&json!("{a,b}"), &Type::TEXT_ARRAY), (Fmt::Text, b"{a,b}".to_vec()));
    }

    #[test]
    fn domains_bind_in_their_base_form() {
        let positive = Type::new("positive".into(), 90_001, Kind::Domain(Type::INT4), "public".into());
        assert_eq!(wire(&json!(7), &positive), (Fmt::Binary, 7i32.to_be_bytes().to_vec()));
        let over_date = Type::new("d".into(), 90_002, Kind::Domain(Type::DATE), "public".into());
        assert_eq!(wire(&json!("2020-01-02"), &over_date).0, Fmt::Binary);
        let over_inet = Type::new("addr".into(), 90_003, Kind::Domain(Type::INET), "public".into());
        assert_eq!(wire(&json!("10.0.0.1"), &over_inet), (Fmt::Text, b"10.0.0.1".to_vec()));
    }

    #[test]
    fn array_literal_quotes_what_the_parser_would_misread() {
        assert_eq!(array_text_literal(&json!(["null", "NULL", "", "a,b", "{", "\\"])), r#"{"null","NULL","","a,b","{","\\"}"#);
    }
}
