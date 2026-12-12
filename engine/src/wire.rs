//! Streaming writer for the rich envelope `ffi_conn_exec_query` returns.
//!
//! Cells are rendered straight into one byte buffer instead of building a
//! `serde_json::Value` tree per row (one allocation per string cell, one `Vec`
//! per row) and serialising the tree afterwards. Scalar types the application
//! workloads use most have a direct path; every other type (arrays, JSON,
//! BYTEA, INTERVAL) is hydrated by `hydrate_column` and serialised by
//! `serde_json`, so a cell's JSON is the same value it always was.

use super::{hydrate_column, NumericText, TextFallback};
use tokio_postgres::types::Type;

const DIGITS: &[u8; 200] = b"0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

pub(crate) fn push_u64(out: &mut Vec<u8>, mut n: u64) {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    while n >= 100 {
        let rem = (n % 100) as usize * 2;
        n /= 100;
        pos -= 2;
        buf[pos] = DIGITS[rem];
        buf[pos + 1] = DIGITS[rem + 1];
    }
    if n >= 10 {
        let rem = n as usize * 2;
        pos -= 2;
        buf[pos] = DIGITS[rem];
        buf[pos + 1] = DIGITS[rem + 1];
    } else {
        pos -= 1;
        buf[pos] = b'0' + n as u8;
    }
    out.extend_from_slice(&buf[pos..]);
}

pub(crate) fn push_i64(out: &mut Vec<u8>, n: i64) {
    if n < 0 {
        out.push(b'-');
    }
    push_u64(out, n.unsigned_abs());
}

/// A JSON string literal: raw bytes when nothing needs escaping, otherwise
/// `serde_json`'s escaping.
pub(crate) fn push_str(out: &mut Vec<u8>, s: &str) {
    if needs_escape(s.as_bytes()).0 {
        // Writing into a Vec cannot fail.
        let _ = serde_json::to_writer(&mut *out, s);
    } else {
        push_plain(out, s.as_bytes());
    }
}

fn push_plain(out: &mut Vec<u8>, s: &[u8]) {
    out.reserve(s.len() + 2);
    out.push(b'"');
    out.extend_from_slice(s);
    out.push(b'"');
}

/// Whether `b` has a byte JSON must escape (a control character, `"`, `\`), and
/// whether it has a non-ASCII byte: eight bytes at a time.
fn needs_escape(b: &[u8]) -> (bool, bool) {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let mut high = 0u64;
    let mut chunks = b.chunks_exact(8);
    for chunk in &mut chunks {
        let w = u64::from_le_bytes(chunk.try_into().unwrap_or([0; 8]));
        high |= w;
        let control = w.wrapping_sub(LO * 0x20) & !w;
        let quote = w ^ (LO * 0x22);
        let quote = quote.wrapping_sub(LO) & !quote;
        let slash = w ^ (LO * 0x5c);
        let slash = slash.wrapping_sub(LO) & !slash;
        if (control | quote | slash) & HI != 0 {
            return (true, high & HI != 0);
        }
    }
    let mut escape = false;
    for &byte in chunks.remainder() {
        high |= u64::from(byte);
        escape |= byte < 0x20 || byte == b'"' || byte == b'\\';
    }
    (escape, high & HI != 0)
}

/// A text cell's bytes as a JSON string (invalid UTF-8 as U+FFFD).
fn push_text(out: &mut Vec<u8>, raw: &[u8]) {
    match needs_escape(raw) {
        (false, false) => push_plain(out, raw),
        _ => push_str(out, &String::from_utf8_lossy(raw)),
    }
}

/// A float as a JSON number. A non-finite one is written as the literal
/// `NaN` / `Infinity` / `-Infinity` that Python's `json` reads (orjson refuses
/// it, and the caller then falls back to `json`); serde_json would write null.
fn push_float(out: &mut Vec<u8>, v: f64) {
    if v.is_nan() {
        out.extend_from_slice(b"NaN");
    } else if v.is_infinite() {
        out.extend_from_slice(if v > 0.0 { b"Infinity" } else { b"-Infinity" });
    } else {
        let _ = serde_json::to_writer(&mut *out, &v);
    }
}

fn push_null(out: &mut Vec<u8>) {
    out.extend_from_slice(b"null");
}

fn push_2(out: &mut Vec<u8>, n: u8) {
    let i = usize::from(n) * 2;
    out.push(DIGITS[i]);
    out.push(DIGITS[i + 1]);
}

fn push_4(out: &mut Vec<u8>, n: u16) {
    push_2(out, (n / 100) as u8);
    push_2(out, (n % 100) as u8);
}

/// `HH:MM:SS[.ffffff]`, Python's `time.isoformat`.
fn push_time(out: &mut Vec<u8>, t: time::Time) {
    push_2(out, t.hour());
    out.push(b':');
    push_2(out, t.minute());
    out.push(b':');
    push_2(out, t.second());
    let micros = t.microsecond();
    if micros != 0 {
        out.push(b'.');
        push_4(out, (micros / 100) as u16);
        push_2(out, (micros % 100) as u8);
    }
}

/// `YYYY-MM-DD` for years 0..=9999; the caller falls back for others.
fn push_date(out: &mut Vec<u8>, d: time::Date) {
    push_4(out, d.year() as u16);
    out.push(b'-');
    push_2(out, u8::from(d.month()));
    out.push(b'-');
    push_2(out, d.day());
}

fn year_in_range(d: time::Date) -> bool {
    (0..=9999).contains(&d.year())
}

fn push_quoted_fn(out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>)) {
    out.push(b'"');
    f(out);
    out.push(b'"');
}

/// NUMERIC's text form (what `numeric_to_text` renders) as a JSON string,
/// written straight into `out`. False, with `out` untouched, for a value the
/// text form cannot express (the caller writes null).
fn push_numeric(out: &mut Vec<u8>, raw: &[u8]) -> bool {
    if raw.len() < 8 {
        return false;
    }
    let ndigits = i16::from_be_bytes([raw[0], raw[1]]);
    let weight = i32::from(i16::from_be_bytes([raw[2], raw[3]]));
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]);
    let Ok(count) = usize::try_from(ndigits) else {
        return false;
    };
    if 8 + 2 * count != raw.len() {
        return false;
    }
    match sign {
        0xc000 => {
            push_str(out, "NaN");
            return true;
        }
        0xd000 => {
            push_str(out, "Infinity");
            return true;
        }
        0xf000 => {
            push_str(out, "-Infinity");
            return true;
        }
        _ => {}
    }
    // Base-10000 digit at exponent `w` (0 = the units group); a digit the
    // value does not store is 0.
    let digit_at = |w: i32| -> u16 {
        match usize::try_from(weight - w) {
            Ok(at) if at < count => u16::from_be_bytes([raw[8 + 2 * at], raw[9 + 2 * at]]),
            _ => 0,
        }
    };
    if (0..count).any(|at| u16::from_be_bytes([raw[8 + 2 * at], raw[9 + 2 * at]]) > 9999) {
        return false;
    }
    out.push(b'"');
    if sign == 0x4000 {
        out.push(b'-');
    }
    if weight < 0 {
        out.push(b'0');
    } else {
        push_u64(out, u64::from(digit_at(weight)));
        for w in (0..weight).rev() {
            push_4(out, digit_at(w));
        }
    }
    if dscale > 0 {
        out.push(b'.');
        let mut written = 0u16;
        let mut w: i32 = -1;
        while written < dscale {
            let d = digit_at(w);
            let take = usize::from((dscale - written).min(4));
            let group = [
                b'0' + (d / 1000) as u8,
                b'0' + (d / 100 % 10) as u8,
                b'0' + (d / 10 % 10) as u8,
                b'0' + (d % 10) as u8,
            ];
            out.extend_from_slice(&group[..take]);
            written += take as u16;
            w -= 1;
        }
    }
    out.push(b'"');
    true
}

/// A JSONB cell's wire form: a version byte (1) then the JSON text.
struct JsonbText<'a>(&'a [u8]);

impl<'a> tokio_postgres::types::FromSql<'a> for JsonbText<'a> {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        match raw.split_first() {
            Some((1, body)) => Ok(JsonbText(body)),
            _ => Err("unsupported jsonb version".into()),
        }
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONB
    }
}

/// Append a JSONB cell's JSON text without the blanks PostgreSQL puts after
/// `:` and `,`. Text holding a number that the serde_json round trip
/// (`hydrate_column`) would not carry through unchanged, one of 16 or more
/// digits in a row or with an exponent, is refused: nothing is appended and
/// the caller takes that path.
fn push_jsonb(out: &mut Vec<u8>, body: &[u8]) -> bool {
    if std::str::from_utf8(body).is_err() {
        return false;
    }
    let mark = out.len();
    out.reserve(body.len());
    let (mut in_str, mut esc, mut run, mut prev, mut seg) = (false, false, 0u32, 0u8, 0usize);
    for (i, &c) in body.iter().enumerate() {
        if in_str {
            if esc {
                esc = false;
            } else if c == b'\\' {
                esc = true;
            } else if c == b'"' {
                in_str = false;
            }
            continue;
        }
        match c {
            b'"' => {
                in_str = true;
                run = 0;
            }
            b'0'..=b'9' => {
                run += 1;
                if run >= 16 {
                    out.truncate(mark);
                    return false;
                }
            }
            b'e' | b'E' if prev.is_ascii_digit() => {
                out.truncate(mark);
                return false;
            }
            b' ' => {
                out.extend_from_slice(&body[seg..i]);
                seg = i + 1;
                run = 0;
            }
            _ => run = 0,
        }
        prev = c;
    }
    out.extend_from_slice(&body[seg..]);
    true
}

/// The rich envelope `{"columns":[...],"rows":[...],"rows_affected":N}`,
/// built row by row so a row is rendered as soon as the wire delivers it
/// (while the server is still producing the next ones) and never held.
///
/// A caller that asks for columns (`COLUMNAR` in its `known` word) gets, for a result
/// of more than `t` rows (`t` is in the word too, see `COLUMNAR_ROWS_SHIFT`),
/// `"cols":[[c0 of every row],[c1 ...],...]` in place of `"rows"`: Python then has its
/// columns without transposing the rows, and parses one array per column instead of
/// one per row. The first `t` rows are held until it is known whether there are more:
/// a small result stays in `"rows"` (a few rows are cheaper to build records from
/// row by row).
pub(crate) struct Envelope {
    out: Vec<u8>,
    rows: usize,
    columnar: Option<Columnar>,
}

/// The `known` bit that asks for the columnar form. A `known` word is the
/// columns signature (below 2^56) with the columnar request above it: `COLUMNAR`
/// and, from `COLUMNAR_ROWS_SHIFT`, six bits with the number of rows up to which
/// the caller wants the row form.
pub(crate) const COLUMNAR: u64 = 1 << 62;
const COLUMNAR_ROWS_SHIFT: u32 = 56;
const SIGNATURE_BITS: u32 = 56;

struct Columnar {
    /// Rows up to this many are sent as rows.
    small: usize,
    held: Vec<crate::sio::Row>,
    cols: Vec<Vec<u8>>,
}

/// A statement's column list as one number (FNV-1a over the names and type OIDs),
/// at least 2 and below 2^56: a caller that kept the columns of an earlier reply
/// names them by it (see `Envelope::with_known`).
pub(crate) fn columns_signature(statement: &crate::sio::Statement) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for c in statement.columns() {
        for &b in c.name().as_bytes() {
            h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
        h = (h ^ 0xff).wrapping_mul(0x0100_0000_01b3);
        for b in c.type_().oid().to_le_bytes() {
            h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    (h & ((1 << SIGNATURE_BITS) - 1)).max(2)
}

impl Envelope {
    /// The envelope's header. With a nonzero `known` (the caller wants the columns'
    /// signature) the envelope starts `{"sig":N,`; when `known` equals that
    /// signature the caller already has the columns and they are left out. The
    /// `COLUMNAR` bit of `known` asks for the columnar form (see `Envelope`). A
    /// statement with no columns has no signature.
    pub(crate) fn with_known(statement: &crate::sio::Statement, known: u64) -> Envelope {
        let columnar = known & COLUMNAR != 0 && !statement.columns().is_empty();
        let small = ((known >> COLUMNAR_ROWS_SHIFT) & 0x3f) as usize;
        let known = known & ((1 << SIGNATURE_BITS) - 1);
        let mut out: Vec<u8> = Vec::with_capacity(4096);
        out.push(b'{');
        let mut named = false;
        if known != 0 && !statement.columns().is_empty() {
            let signature = columns_signature(statement);
            out.extend_from_slice(b"\"sig\":");
            push_u64(&mut out, signature);
            out.push(b',');
            named = signature == known;
        }
        if !named {
            out.extend_from_slice(b"\"columns\":[");
            for (i, c) in statement.columns().iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"name\":");
                push_str(&mut out, c.name());
                out.extend_from_slice(b",\"oid\":");
                push_u64(&mut out, u64::from(c.type_().oid()));
                out.push(b'}');
            }
            out.extend_from_slice(b"],");
        }
        if columnar {
            return Envelope {
                out,
                rows: 0,
                columnar: Some(Columnar {
                    small,
                    held: Vec::new(),
                    cols: Vec::new(),
                }),
            };
        }
        out.extend_from_slice(b"\"rows\":[");
        Envelope {
            out,
            rows: 0,
            columnar: None,
        }
    }

    pub(crate) fn push_row(&mut self, row: crate::sio::Row) {
        if let Some(columnar) = &mut self.columnar {
            self.rows += 1;
            if columnar.cols.is_empty() {
                if columnar.held.len() < columnar.small {
                    columnar.held.push(row);
                    return;
                }
                columnar.cols = (0..row.columns().len())
                    .map(|_| Vec::with_capacity(1024))
                    .collect();
                for held in std::mem::take(&mut columnar.held) {
                    push_columns(&mut columnar.cols, &held);
                }
            }
            push_columns(&mut columnar.cols, &row);
            return;
        }
        push_row_into(&mut self.out, self.rows, &row);
        self.rows += 1;
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn finish(mut self, rows_affected: u64) -> String {
        if let Some(columnar) = self.columnar.take() {
            if columnar.cols.is_empty() {
                self.out.extend_from_slice(b"\"rows\":[");
                for (i, row) in columnar.held.iter().enumerate() {
                    push_row_into(&mut self.out, i, row);
                }
            } else {
                let total: usize = columnar.cols.iter().map(|c| c.len() + 1).sum();
                self.out.reserve(total + 32);
                self.out.extend_from_slice(b"\"cols\":[");
                for (i, col) in columnar.cols.iter().enumerate() {
                    if i > 0 {
                        self.out.push(b',');
                    }
                    self.out.push(b'[');
                    self.out.extend_from_slice(col);
                    self.out.push(b']');
                }
            }
        }
        self.out.extend_from_slice(b"],\"rows_affected\":");
        push_u64(&mut self.out, rows_affected);
        self.out.push(b'}');
        // Every byte written is ASCII punctuation or JSON-escaped UTF-8.
        String::from_utf8(self.out)
            .unwrap_or_else(|_| "{\"error\":{\"message\":\"result is not valid UTF-8\"}}".into())
    }
}

/// `row` as the `index`th element of the `"rows"` array.
fn push_row_into(out: &mut Vec<u8>, index: usize, row: &crate::sio::Row) {
    if index > 0 {
        out.push(b',');
    }
    out.push(b'[');
    for i in 0..row.columns().len() {
        if i > 0 {
            out.push(b',');
        }
        write_cell(out, row, i);
    }
    out.push(b']');
}

/// `row`'s cells at the end of the per-column arrays.
fn push_columns(cols: &mut [Vec<u8>], row: &crate::sio::Row) {
    for (i, col) in cols.iter_mut().enumerate() {
        if !col.is_empty() {
            col.push(b',');
        }
        write_cell(col, row, i);
    }
}

/// Render one cell as JSON.
pub(crate) fn write_cell(out: &mut Vec<u8>, row: &crate::sio::Row, idx: usize) {
    let column = &row.columns()[idx];
    if !column.is_binary() {
        return write_text_cell(out, row, idx);
    }
    let Some(raw) = row.get_raw(idx) else {
        return push_null(out);
    };
    if !fast_cell(out, column.type_(), raw) {
        write_cell_general(out, row, idx);
    }
}

/// The cell's JSON for the types that are plain bytes on the wire, read in place.
/// False, with `out` as it was, for a type or a value that the general path owns
/// (an unusual width, a date no JSON consumer takes as such...).
fn fast_cell(out: &mut Vec<u8>, ty: &Type, raw: &[u8]) -> bool {
    match ty {
        &Type::INT4 => match <[u8; 4]>::try_from(raw) {
            Ok(b) => push_i64(out, i64::from(i32::from_be_bytes(b))),
            Err(_) => return false,
        },
        &Type::INT8 => match <[u8; 8]>::try_from(raw) {
            Ok(b) => push_i64(out, i64::from_be_bytes(b)),
            Err(_) => return false,
        },
        &Type::INT2 => match <[u8; 2]>::try_from(raw) {
            Ok(b) => push_i64(out, i64::from(i16::from_be_bytes(b))),
            Err(_) => return false,
        },
        &Type::BOOL => match raw {
            [0] => out.extend_from_slice(b"false"),
            [1] => out.extend_from_slice(b"true"),
            _ => return false,
        },
        &Type::FLOAT8 => match <[u8; 8]>::try_from(raw) {
            Ok(b) => push_float(out, f64::from_be_bytes(b)),
            Err(_) => return false,
        },
        &Type::UUID => {
            if raw.len() != 16 {
                return false;
            }
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.reserve(34);
            out.push(b'"');
            for &b in raw {
                out.push(HEX[usize::from(b >> 4)]);
                out.push(HEX[usize::from(b & 15)]);
            }
            out.push(b'"');
        }
        &Type::DATE => {
            let Ok(b) = <[u8; 4]>::try_from(raw) else {
                return false;
            };
            let (year, month, day) = civil(i64::from(i32::from_be_bytes(b)));
            if !(0..=9999).contains(&year) {
                return false;
            }
            out.push(b'"');
            push_ymd(out, year, month, day);
            out.push(b'"');
        }
        &Type::TIMESTAMP | &Type::TIMESTAMPTZ => {
            let Ok(b) = <[u8; 8]>::try_from(raw) else {
                return false;
            };
            let micros = i64::from_be_bytes(b);
            let (year, month, day) = civil(micros.div_euclid(86_400_000_000));
            if !(0..=9999).contains(&year) {
                return false;
            }
            let of_day = micros.rem_euclid(86_400_000_000);
            let secs = of_day / 1_000_000;
            out.push(b'"');
            push_ymd(out, year, month, day);
            out.push(b'T');
            push_2(out, (secs / 3600) as u8);
            out.push(b':');
            push_2(out, (secs / 60 % 60) as u8);
            out.push(b':');
            push_2(out, (secs % 60) as u8);
            let frac = (of_day % 1_000_000) as u32;
            if frac != 0 {
                out.push(b'.');
                push_4(out, (frac / 100) as u16);
                push_2(out, (frac % 100) as u8);
            }
            if *ty == Type::TIMESTAMPTZ {
                out.push(b'Z');
            }
            out.push(b'"');
        }
        &Type::TEXT | &Type::VARCHAR => push_text(out, raw),
        _ => {
            if let tokio_postgres::types::Kind::Array(member) = ty.kind() {
                return push_array(out, member, raw);
            }
            return false;
        }
    }
    true
}

/// `YYYY-MM-DD`.
fn push_ymd(out: &mut Vec<u8>, year: i64, month: u32, day: u32) {
    push_4(out, year as u16);
    out.push(b'-');
    push_2(out, month as u8);
    out.push(b'-');
    push_2(out, day as u8);
}

/// The civil date of a day count from 2000-01-01 (PostgreSQL's epoch), proleptic
/// Gregorian, as (year, month, day).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 10957 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// A one-dimensional array of ints, bools or text as a JSON array, read in place.
/// False, with `out` as it was, for any other array (the general path renders it).
fn push_array(out: &mut Vec<u8>, member: &Type, raw: &[u8]) -> bool {
    let element_ok = matches!(
        *member,
        Type::INT2 | Type::INT4 | Type::INT8 | Type::BOOL | Type::TEXT | Type::VARCHAR
    );
    if !element_ok || raw.len() < 12 {
        return false;
    }
    let word = |at: usize| raw.get(at..at + 4).and_then(|b| <[u8; 4]>::try_from(b).ok());
    let Some(ndim) = word(0).map(i32::from_be_bytes) else {
        return false;
    };
    if ndim == 0 {
        out.extend_from_slice(b"[]");
        return true;
    }
    let Some(count) = word(12).map(i32::from_be_bytes) else {
        return false;
    };
    if ndim != 1 || count < 0 {
        return false;
    }
    let start = out.len();
    out.push(b'[');
    let mut at = 20;
    for i in 0..count {
        if i > 0 {
            out.push(b',');
        }
        let Some(len) = word(at).map(i32::from_be_bytes) else {
            out.truncate(start);
            return false;
        };
        at += 4;
        if len < 0 {
            push_null(out);
            continue;
        }
        let Some(element) = raw.get(at..at + len as usize) else {
            out.truncate(start);
            return false;
        };
        at += len as usize;
        let done = match *member {
            Type::INT4 => <[u8; 4]>::try_from(element)
                .map(|b| push_i64(out, i64::from(i32::from_be_bytes(b))))
                .is_ok(),
            Type::INT8 => <[u8; 8]>::try_from(element)
                .map(|b| push_i64(out, i64::from_be_bytes(b)))
                .is_ok(),
            Type::INT2 => <[u8; 2]>::try_from(element)
                .map(|b| push_i64(out, i64::from(i16::from_be_bytes(b))))
                .is_ok(),
            Type::BOOL => match element {
                [0] => {
                    out.extend_from_slice(b"false");
                    true
                }
                [1] => {
                    out.extend_from_slice(b"true");
                    true
                }
                _ => false,
            },
            _ => {
                push_text(out, element);
                true
            }
        };
        if !done {
            out.truncate(start);
            return false;
        }
    }
    if at != raw.len() {
        out.truncate(start);
        return false;
    }
    out.push(b']');
    true
}

/// `write_cell` for what `fast_cell` does not take: decoded by the driver's types.
fn write_cell_general(out: &mut Vec<u8>, row: &crate::sio::Row, idx: usize) {
    let column = &row.columns()[idx];
    let ty = column.type_();
    match ty {
        &Type::INT2 => match row.try_get::<_, Option<i16>>(idx) {
            Ok(Some(v)) => push_i64(out, i64::from(v)),
            _ => push_null(out),
        },
        &Type::INT4 => match row.try_get::<_, Option<i32>>(idx) {
            Ok(Some(v)) => push_i64(out, i64::from(v)),
            _ => push_null(out),
        },
        &Type::INT8 => match row.try_get::<_, Option<i64>>(idx) {
            Ok(Some(v)) => push_i64(out, v),
            _ => push_null(out),
        },
        &Type::OID => match row.try_get::<_, Option<u32>>(idx) {
            Ok(Some(v)) => push_u64(out, u64::from(v)),
            _ => push_null(out),
        },
        &Type::FLOAT4 => match row.try_get::<_, Option<f32>>(idx) {
            Ok(Some(v)) => push_float(out, f64::from(v)),
            _ => push_null(out),
        },
        &Type::FLOAT8 => match row.try_get::<_, Option<f64>>(idx) {
            Ok(Some(v)) => push_float(out, v),
            _ => push_null(out),
        },
        &Type::BOOL => match row.try_get::<_, Option<bool>>(idx) {
            Ok(Some(true)) => out.extend_from_slice(b"true"),
            Ok(Some(false)) => out.extend_from_slice(b"false"),
            _ => push_null(out),
        },
        &Type::NUMERIC => match row.try_get::<_, Option<NumericText>>(idx) {
            Ok(Some(n)) => {
                if !push_numeric(out, n.0) {
                    push_null(out);
                }
            }
            _ => push_null(out),
        },
        // 32 lower-case hex digits, no hyphens: the Python layer builds the
        // `uuid.UUID` from the integer the digits spell, which is cheaper than
        // parsing the hyphenated form.
        &Type::UUID => match row.try_get::<_, Option<uuid::Uuid>>(idx) {
            Ok(Some(u)) => push_quoted_fn(out, |o| {
                let mut buf = uuid::Uuid::encode_buffer();
                o.extend_from_slice(u.simple().encode_lower(&mut buf).as_bytes());
            }),
            _ => push_null(out),
        },
        &Type::DATE => match row.try_get::<_, Option<time::Date>>(idx) {
            Ok(Some(d)) if year_in_range(d) => push_quoted_fn(out, |o| push_date(o, d)),
            _ => temporal_fallback(out, row, idx),
        },
        &Type::TIME => match row.try_get::<_, Option<time::Time>>(idx) {
            Ok(Some(t)) => push_quoted_fn(out, |o| push_time(o, t)),
            _ => push_null(out),
        },
        &Type::TIMESTAMP => match row.try_get::<_, Option<time::PrimitiveDateTime>>(idx) {
            Ok(Some(t)) if year_in_range(t.date()) => push_quoted_fn(out, |o| {
                push_date(o, t.date());
                o.push(b'T');
                push_time(o, t.time());
            }),
            _ => temporal_fallback(out, row, idx),
        },
        &Type::TIMESTAMPTZ => match row.try_get::<_, Option<time::OffsetDateTime>>(idx) {
            Ok(Some(t)) if year_in_range(t.date()) => push_quoted_fn(out, |o| {
                push_date(o, t.date());
                o.push(b'T');
                push_time(o, t.time());
                let mins = t.offset().whole_minutes();
                if mins == 0 {
                    o.push(b'Z');
                } else {
                    o.push(if mins < 0 { b'-' } else { b'+' });
                    let am = mins.unsigned_abs();
                    push_2(o, (am / 60) as u8);
                    o.push(b':');
                    push_2(o, (am % 60) as u8);
                }
            }),
            _ => temporal_fallback(out, row, idx),
        },
        &Type::JSONB => match row.try_get::<_, Option<JsonbText>>(idx) {
            Ok(Some(JsonbText(body))) if push_jsonb(out, body) => {}
            _ => fallback(out, row, idx),
        },
        &Type::JSON | &Type::BYTEA | &Type::INTERVAL => fallback(out, row, idx),
        _ if matches!(ty.kind(), tokio_postgres::types::Kind::Array(_)) => {
            fallback(out, row, idx)
        }
        _ => match row.try_get::<_, Option<TextFallback>>(idx) {
            Ok(Some(t)) => push_str(out, &String::from_utf8_lossy(t.0)),
            _ => push_null(out),
        },
    }
}

/// A DATE/TIMESTAMP/TIMESTAMPTZ the `time` crate cannot hold: an infinite value
/// (as asyncpg's extreme Python value), or the general fallback.
fn temporal_fallback(out: &mut Vec<u8>, row: &crate::sio::Row, idx: usize) {
    let infinite = row
        .get_raw(idx)
        .and_then(|raw| crate::codec::infinite_temporal(row.columns()[idx].type_(), raw));
    match infinite {
        Some(text) => push_quoted_fn(out, |o| o.extend_from_slice(text.as_bytes())),
        None => fallback(out, row, idx),
    }
}

fn fallback(out: &mut Vec<u8>, row: &crate::sio::Row, idx: usize) {
    let value = hydrate_column(row, idx);
    let _ = serde_json::to_writer(&mut *out, &value);
}

/// A cell the server sent in its text output form: a string, or for an array
/// its elements (nested arrays for further dimensions) as strings.
fn write_text_cell(out: &mut Vec<u8>, row: &crate::sio::Row, idx: usize) {
    let Some(raw) = row.get_raw(idx) else {
        return push_null(out);
    };
    let text = String::from_utf8_lossy(raw);
    if let tokio_postgres::types::Kind::Array(member) = row.columns()[idx].type_().kind() {
        let delimiter = crate::codec::array_delimiter(member);
        if let Some(value) = crate::codec::array_literal_to_json(&text, delimiter) {
            let _ = serde_json::to_writer(&mut *out, &value);
            return;
        }
    }
    push_str(out, &text);
}
