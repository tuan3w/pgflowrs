//! `find_json`: the response bytes straight from the wire cells.
//!
//! The caller (the Python ORM facade) hands over a `Spec`: for every statement of
//! a flight the names of the columns to render, which columns key the rows to the
//! rows of the statement above, and which relationships hang below. Each row of a
//! statement is rendered once, as it arrives, into that statement's buffer (an
//! object without its closing brace); when the flight is complete the statements
//! are assembled from the last to the first: a row's object gets its relationships'
//! arrays spliced in (the children grouped by key, in arrival order) and the root's
//! objects become the array that is returned. No Python object, no intermediate
//! JSON tree.
//!
//! The rendering of a value is the contract's: ints / floats / bools native, text
//! escaped, uuid lower-case hyphenated, date / time / timestamp as Python's
//! `isoformat()` (`+00:00` for timestamptz), numeric as `str(Decimal)`, enums as
//! their label, JSON / JSONB as they are, arrays nested. A column or value this
//! renderer does not cover (intervals, bytea, ranges, infinite or out-of-range
//! dates, ...) makes the whole result "unsupported": the caller runs the general
//! path instead.

use crate::codec;
use crate::sio::{Column, Row, Statement};
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use tokio_postgres::types::{Kind, Type};

#[derive(Default)]
pub(crate) struct Fx(u64);

impl Hasher for Fx {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }
    fn write_u64(&mut self, v: u64) {
        self.0 = (self.0.rotate_left(5) ^ v).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
    fn write_i64(&mut self, v: i64) {
        self.write_u64(v as u64);
    }
    fn write_usize(&mut self, v: usize) {
        self.write_u64(v as u64);
    }
}

type FxMap<K, V> = HashMap<K, V, BuildHasherDefault<Fx>>;

pub(crate) struct RelSpec {
    /// `,"name":`
    prefix: Vec<u8>,
    child: usize,
    local: Vec<usize>,
    many: bool,
}

pub(crate) struct NodeSpec {
    /// `"name":` per rendered column.
    names: Vec<Vec<u8>>,
    own: Vec<usize>,
    /// 0: every row of the key (a list), 1: the first row, 2: the last row.
    kind: u8,
    rels: Vec<RelSpec>,
}

pub struct Spec {
    nodes: Vec<NodeSpec>,
    /// Every statement is its own root rendered with all of its columns (`Spec::parse_docs`):
    /// the result is one array holding one array of row objects per statement.
    docs: bool,
}

impl Spec {
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn node(&self, index: usize) -> &NodeSpec {
        &self.nodes[index]
    }

    /// Parse `{"nodes":[{"keys":[..],"own":[..],"kind":0,"rels":[{"name":..,"child":..,
    /// "local":[..],"many":true}]}]}`.
    pub fn parse(text: &str) -> Result<Spec, String> {
        let value: serde_json::Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if let Some(count) = value.get("docs").and_then(|d| d.as_u64()) {
            return Ok(Spec::parse_docs(count));
        }
        let nodes = value
            .get("nodes")
            .and_then(|n| n.as_array())
            .ok_or("spec: no nodes")?;
        let positions = |v: Option<&serde_json::Value>| -> Result<Vec<usize>, String> {
            v.and_then(|v| v.as_array())
                .ok_or_else(|| "spec: positions".to_string())?
                .iter()
                .map(|p| {
                    p.as_u64()
                        .map(|p| p as usize)
                        .ok_or_else(|| "spec: position".to_string())
                })
                .collect()
        };
        let mut out = Vec::with_capacity(nodes.len());
        for node in nodes {
            let keys = node
                .get("keys")
                .and_then(|k| k.as_array())
                .ok_or("spec: keys")?;
            let mut names = Vec::with_capacity(keys.len());
            for key in keys {
                let mut name = Vec::new();
                push_str_bytes(&mut name, key.as_str().ok_or("spec: key")?.as_bytes());
                name.push(b':');
                names.push(name);
            }
            let mut rels = Vec::new();
            for rel in node
                .get("rels")
                .and_then(|r| r.as_array())
                .ok_or("spec: rels")?
            {
                let mut prefix = vec![b','];
                push_str_bytes(
                    &mut prefix,
                    rel.get("name")
                        .and_then(|n| n.as_str())
                        .ok_or("spec: rel name")?
                        .as_bytes(),
                );
                prefix.push(b':');
                rels.push(RelSpec {
                    prefix,
                    child: rel
                        .get("child")
                        .and_then(|c| c.as_u64())
                        .ok_or("spec: child")? as usize,
                    local: positions(rel.get("local"))?,
                    many: rel.get("many").and_then(|m| m.as_bool()).unwrap_or(true),
                });
            }
            out.push(NodeSpec {
                names,
                own: positions(node.get("own"))?,
                kind: node.get("kind").and_then(|k| k.as_u64()).unwrap_or(0) as u8,
                rels,
            });
        }
        for (i, node) in out.iter().enumerate() {
            for rel in &node.rels {
                if rel.child <= i || rel.child >= out.len() {
                    return Err("spec: a child must come after its parent".into());
                }
                if rel.local.len() != out[rel.child].own.len() {
                    return Err("spec: a relationship's local key and its child's own key differ in length".into());
                }
            }
            // every statement below the root is grouped by its own key
            if i > 0 && node.own.is_empty() {
                return Err("spec: a node below the root needs an own key".into());
            }
        }
        Ok(Spec { nodes: out, docs: false })
    }

    /// `{"docs":N}`: a pipeline of N independent statements, each rendered as an array of
    /// objects with all of its columns under their names. The nodes are placeholders (a
    /// statement's own node is built from its result columns when it arrives).
    fn parse_docs(count: u64) -> Spec {
        let node = || NodeSpec { names: Vec::new(), own: Vec::new(), kind: 0, rels: Vec::new() };
        Spec { nodes: (0..count).map(|_| node()).collect(), docs: true }
    }

    pub fn is_docs(&self) -> bool {
        self.docs
    }
}

impl NodeSpec {
    /// The node of a statement rendered with every column, named as the server names it.
    pub(crate) fn all_columns(statement: &Statement) -> NodeSpec {
        let names = statement
            .columns()
            .iter()
            .map(|c| {
                let mut name = Vec::new();
                push_str_bytes(&mut name, c.name().as_bytes());
                name.push(b':');
                name
            })
            .collect();
        NodeSpec { names, own: Vec::new(), kind: 0, rels: Vec::new() }
    }
}

// -- value rendering -----------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Scalar {
    Bool,
    I16,
    I32,
    I64,
    U32,
    F32,
    F64,
    Numeric,
    Text,
    Uuid,
    Date,
    Time,
    Timestamp,
    Timestamptz,
    Json,
    Jsonb,
}

#[derive(Clone, Copy, PartialEq)]
enum Cell {
    Scalar(Scalar),
    /// A binary array of a scalar.
    Array(Scalar),
    /// A text-format enum value: its label.
    Enum,
    /// A text-format array of enum labels (the element delimiter).
    EnumArray(u8),
    Unsupported,
}

fn scalar_of(ty: &Type) -> Option<Scalar> {
    Some(match *codec::resolve(ty) {
        Type::BOOL => Scalar::Bool,
        Type::INT2 => Scalar::I16,
        Type::INT4 => Scalar::I32,
        Type::INT8 => Scalar::I64,
        Type::OID => Scalar::U32,
        Type::FLOAT4 => Scalar::F32,
        Type::FLOAT8 => Scalar::F64,
        Type::NUMERIC => Scalar::Numeric,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => Scalar::Text,
        Type::UUID => Scalar::Uuid,
        Type::DATE => Scalar::Date,
        Type::TIME => Scalar::Time,
        Type::TIMESTAMP => Scalar::Timestamp,
        Type::TIMESTAMPTZ => Scalar::Timestamptz,
        Type::JSON => Scalar::Json,
        Type::JSONB => Scalar::Jsonb,
        _ => return None,
    })
}

fn cell_of(column: &Column) -> Cell {
    let ty = codec::resolve(column.type_());
    if column.is_binary() {
        match ty.kind() {
            Kind::Array(member) => scalar_of(member).map_or(Cell::Unsupported, Cell::Array),
            _ => scalar_of(ty).map_or(Cell::Unsupported, Cell::Scalar),
        }
    } else {
        match ty.kind() {
            Kind::Enum(_) => Cell::Enum,
            Kind::Array(member) if matches!(codec::resolve(member).kind(), Kind::Enum(_)) => {
                Cell::EnumArray(codec::array_delimiter(member))
            }
            _ => Cell::Unsupported,
        }
    }
}

const DIGITS: &[u8; 200] = b"0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

use crate::wire::{push_i64, push_u64};

#[inline]
fn push_2(out: &mut Vec<u8>, n: u32) {
    let i = (n as usize) * 2;
    out.extend_from_slice(&DIGITS[i..i + 2]);
}

#[inline]
fn push_4(out: &mut Vec<u8>, n: u32) {
    push_2(out, n / 100);
    push_2(out, n % 100);
}

/// The first byte of `s` that a JSON string needs escaped (`"`, `\`, below 0x20), or
/// `s.len()`.
#[inline]
fn find_escape(s: &[u8]) -> usize {
    let mut i = 0;
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::*;
        // SSE2 is part of the x86_64 baseline.
        unsafe {
            let quote = _mm_set1_epi8(b'"' as i8);
            let slash = _mm_set1_epi8(b'\\' as i8);
            let low = _mm_set1_epi8(0x1f);
            while i + 16 <= s.len() {
                let v = _mm_loadu_si128(s.as_ptr().add(i) as *const __m128i);
                let ctl = _mm_cmpeq_epi8(_mm_min_epu8(v, low), v);
                let hit = _mm_or_si128(
                    ctl,
                    _mm_or_si128(_mm_cmpeq_epi8(v, quote), _mm_cmpeq_epi8(v, slash)),
                );
                let mask = _mm_movemask_epi8(hit);
                if mask != 0 {
                    return i + mask.trailing_zeros() as usize;
                }
                i += 16;
            }
        }
    }
    while i < s.len() {
        let b = s[i];
        if b < 0x20 || b == b'"' || b == b'\\' {
            return i;
        }
        i += 1;
    }
    s.len()
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// A JSON string literal of `s` (UTF-8: non-ASCII bytes pass through).
pub(crate) fn push_str_bytes(out: &mut Vec<u8>, s: &[u8]) {
    out.reserve(s.len() + 2);
    out.push(b'"');
    let mut rest = s;
    loop {
        let at = find_escape(rest);
        out.extend_from_slice(&rest[..at]);
        if at == rest.len() {
            break;
        }
        match rest[at] {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            b => {
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(b >> 4) as usize]);
                out.push(HEX[(b & 15) as usize]);
            }
        }
        rest = &rest[at + 1..];
    }
    out.push(b'"');
}

fn push_float(out: &mut Vec<u8>, v: f64) {
    if v.is_nan() {
        out.extend_from_slice(b"NaN");
    } else if v.is_infinite() {
        out.extend_from_slice(if v > 0.0 { b"Infinity" } else { b"-Infinity" });
    } else {
        let _ = serde_json::to_writer(&mut *out, &v);
    }
}

/// Days since 2000-01-01 to a proleptic Gregorian (year, month, day).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 10957 + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (y + i64::from(m <= 2), m, d)
}

/// `YYYY-MM-DD`; false (nothing written) for a year Python's `date` cannot hold.
fn push_date(out: &mut Vec<u8>, days: i64) -> bool {
    let (y, m, d) = civil(days);
    if !(1..=9999).contains(&y) {
        return false;
    }
    push_4(out, y as u32);
    out.push(b'-');
    push_2(out, m);
    out.push(b'-');
    push_2(out, d);
    true
}

/// `HH:MM:SS[.ffffff]` of microseconds since midnight (`time.isoformat()`).
fn push_time(out: &mut Vec<u8>, micros: i64) {
    let secs = (micros / 1_000_000) as u32;
    let frac = (micros % 1_000_000) as u32;
    push_2(out, secs / 3600);
    out.push(b':');
    push_2(out, secs / 60 % 60);
    out.push(b':');
    push_2(out, secs % 60);
    if frac != 0 {
        out.push(b'.');
        push_4(out, frac / 100);
        push_2(out, frac % 100);
    }
}

const DAY_MICROS: i64 = 86_400_000_000;

fn push_timestamp(out: &mut Vec<u8>, v: i64, tz: bool) -> bool {
    if v == i64::MIN || v == i64::MAX {
        return false;
    }
    out.push(b'"');
    let mark = out.len();
    if !push_date(out, v.div_euclid(DAY_MICROS)) {
        out.truncate(mark - 1);
        return false;
    }
    out.push(b'T');
    push_time(out, v.rem_euclid(DAY_MICROS));
    if tz {
        out.extend_from_slice(b"+00:00");
    }
    out.push(b'"');
    true
}

/// `str(Decimal(text))` of a NUMERIC's binary form, as a JSON string.
fn push_numeric(out: &mut Vec<u8>, raw: &[u8]) -> bool {
    if raw.len() < 8 {
        return false;
    }
    let ndigits = i16::from_be_bytes([raw[0], raw[1]]);
    let weight = i32::from(i16::from_be_bytes([raw[2], raw[3]]));
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = i32::from(u16::from_be_bytes([raw[6], raw[7]]));
    let Ok(count) = usize::try_from(ndigits) else {
        return false;
    };
    if 8 + 2 * count != raw.len() {
        return false;
    }
    match sign {
        0xc000 => {
            out.extend_from_slice(b"\"NaN\"");
            return true;
        }
        0xd000 => {
            out.extend_from_slice(b"\"Infinity\"");
            return true;
        }
        0xf000 => {
            out.extend_from_slice(b"\"-Infinity\"");
            return true;
        }
        0 | 0x4000 => {}
        _ => return false,
    }
    let digit_at = |w: i32| -> u32 {
        match usize::try_from(weight - w) {
            Ok(at) if at < count => u32::from(u16::from_be_bytes([raw[8 + 2 * at], raw[9 + 2 * at]])),
            _ => 0,
        }
    };
    if (0..count).any(|at| u16::from_be_bytes([raw[8 + 2 * at], raw[9 + 2 * at]]) > 9999) {
        return false;
    }
    out.push(b'"');
    let start = out.len();
    if sign == 0x4000 {
        out.push(b'-');
    }
    let digits_from = out.len();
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
        let mut written = 0;
        let mut w: i32 = -1;
        while written < dscale {
            let d = digit_at(w);
            let take = (dscale - written).min(4) as usize;
            let group = [
                b'0' + (d / 1000) as u8,
                b'0' + (d / 100 % 10) as u8,
                b'0' + (d / 10 % 10) as u8,
                b'0' + (d % 10) as u8,
            ];
            out.extend_from_slice(&group[..take]);
            written += take as i32;
            w -= 1;
        }
    }
    // Python writes a Decimal with an exponent below -6 (adjusted) in scientific form.
    let plain = &out[digits_from..];
    let first = plain.iter().position(|&b| b != b'0' && b != b'.');
    let ncoef = match first {
        Some(at) => plain[at..].iter().filter(|&&b| b != b'.').count() as i32,
        None => 1,
    };
    let adjusted = -dscale + ncoef - 1;
    if adjusted < -6 {
        let coefficient: Vec<u8> = match first {
            Some(at) => plain[at..].iter().copied().filter(|&b| b != b'.').collect(),
            None => vec![b'0'],
        };
        out.truncate(digits_from);
        out.push(coefficient[0]);
        if coefficient.len() > 1 {
            out.push(b'.');
            out.extend_from_slice(&coefficient[1..]);
        }
        out.extend_from_slice(b"E-");
        push_u64(out, u64::from((-adjusted) as u32));
    }
    let _ = start;
    out.push(b'"');
    true
}

fn push_uuid(out: &mut Vec<u8>, raw: &[u8]) -> bool {
    if raw.len() != 16 {
        return false;
    }
    let mut buf = [0u8; 38];
    buf[0] = b'"';
    let mut at = 1;
    for (i, &b) in raw.iter().enumerate() {
        if i == 4 || i == 6 || i == 8 || i == 10 {
            buf[at] = b'-';
            at += 1;
        }
        buf[at] = HEX[(b >> 4) as usize];
        buf[at + 1] = HEX[(b & 15) as usize];
        at += 2;
    }
    buf[at] = b'"';
    out.extend_from_slice(&buf[..at + 1]);
    true
}

fn render_scalar(kind: Scalar, raw: &[u8], out: &mut Vec<u8>) -> bool {
    macro_rules! int {
        ($t:ty) => {{
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            push_i64(out, i64::from(<$t>::from_be_bytes(bytes)));
            true
        }};
    }
    match kind {
        Scalar::Bool => {
            if raw.len() != 1 {
                return false;
            }
            out.extend_from_slice(if raw[0] != 0 { b"true" } else { b"false" });
            true
        }
        Scalar::I16 => int!(i16),
        Scalar::I32 => int!(i32),
        Scalar::I64 => int!(i64),
        Scalar::U32 => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            push_u64(out, u64::from(u32::from_be_bytes(bytes)));
            true
        }
        Scalar::F32 => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            push_float(out, f64::from(f32::from_be_bytes(bytes)));
            true
        }
        Scalar::F64 => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            push_float(out, f64::from_be_bytes(bytes));
            true
        }
        Scalar::Numeric => push_numeric(out, raw),
        Scalar::Text => {
            push_str_bytes(out, raw);
            true
        }
        Scalar::Uuid => push_uuid(out, raw),
        Scalar::Date => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            let days = i64::from(i32::from_be_bytes(bytes));
            out.push(b'"');
            if !push_date(out, days) {
                out.truncate(out.len() - 1);
                return false;
            }
            out.push(b'"');
            true
        }
        Scalar::Time => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            let micros = i64::from_be_bytes(bytes);
            if !(0..DAY_MICROS).contains(&micros) {
                return false;
            }
            out.push(b'"');
            push_time(out, micros);
            out.push(b'"');
            true
        }
        Scalar::Timestamp | Scalar::Timestamptz => {
            let Ok(bytes) = raw.try_into() else {
                return false;
            };
            push_timestamp(out, i64::from_be_bytes(bytes), kind == Scalar::Timestamptz)
        }
        Scalar::Json => {
            out.extend_from_slice(raw);
            !raw.is_empty()
        }
        Scalar::Jsonb => match raw.split_first() {
            Some((1, body)) if !body.is_empty() => {
                out.extend_from_slice(body);
                true
            }
            _ => false,
        },
    }
}

fn be_i32(raw: &[u8], at: usize) -> Option<i32> {
    Some(i32::from_be_bytes(raw.get(at..at + 4)?.try_into().ok()?))
}

/// A binary array as nested JSON arrays.
fn render_array(kind: Scalar, raw: &[u8], out: &mut Vec<u8>) -> bool {
    let (Some(ndim), Some(_flags), Some(_elem)) = (be_i32(raw, 0), be_i32(raw, 4), be_i32(raw, 8))
    else {
        return false;
    };
    if !(0..=6).contains(&ndim) {
        return false;
    }
    let ndim = ndim as usize;
    if ndim == 0 {
        out.extend_from_slice(b"[]");
        return true;
    }
    let mut dims = [0usize; 6];
    let mut total = 1usize;
    for (d, slot) in dims.iter_mut().enumerate().take(ndim) {
        let Some(len) = be_i32(raw, 12 + 8 * d) else {
            return false;
        };
        let Ok(len) = usize::try_from(len) else {
            return false;
        };
        *slot = len;
        total = match total.checked_mul(len) {
            Some(t) => t,
            None => return false,
        };
    }
    let mut at = 12 + 8 * ndim;
    // a stack of (remaining elements in the open array) per dimension
    let mut left = [0usize; 6];
    let mut depth = 0;
    if total == 0 {
        out.extend_from_slice(b"[]");
        return true;
    }
    // open the first path
    while depth < ndim {
        out.push(b'[');
        left[depth] = dims[depth];
        depth += 1;
    }
    for _ in 0..total {
        let Some(len) = be_i32(raw, at) else {
            return false;
        };
        at += 4;
        if len < 0 {
            out.extend_from_slice(b"null");
        } else {
            let len = len as usize;
            let Some(cell) = raw.get(at..at + len) else {
                return false;
            };
            at += len;
            if !render_scalar(kind, cell, out) {
                return false;
            }
        }
        // advance: close finished arrays, separate or reopen
        let mut d = ndim;
        loop {
            d -= 1;
            left[d] -= 1;
            if left[d] == 0 {
                out.push(b']');
                if d == 0 {
                    return at == raw.len();
                }
            } else {
                out.push(b',');
                for dd in d + 1..ndim {
                    out.push(b'[');
                    left[dd] = dims[dd];
                }
                break;
            }
        }
    }
    false
}

fn render_cell(cell: Cell, raw: Option<&[u8]>, out: &mut Vec<u8>) -> bool {
    let Some(raw) = raw else {
        out.extend_from_slice(b"null");
        return true;
    };
    match cell {
        Cell::Scalar(kind) => render_scalar(kind, raw, out),
        Cell::Array(kind) => render_array(kind, raw, out),
        Cell::Enum => {
            push_str_bytes(out, raw);
            true
        }
        Cell::EnumArray(delimiter) => {
            let Ok(text) = std::str::from_utf8(raw) else {
                return false;
            };
            match codec::array_literal_to_json(text, delimiter) {
                Some(value) => serde_json::to_writer(&mut *out, &value).is_ok(),
                None => false,
            }
        }
        Cell::Unsupported => false,
    }
}

// -- keys ---------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum KeyEnc {
    Int,
    Raw,
    No,
}

fn key_enc(cell: Cell) -> KeyEnc {
    match cell {
        Cell::Scalar(Scalar::I16 | Scalar::I32 | Scalar::I64 | Scalar::U32) => KeyEnc::Int,
        Cell::Scalar(
            Scalar::Bool
            | Scalar::Uuid
            | Scalar::Text
            | Scalar::Date
            | Scalar::Time
            | Scalar::Timestamp
            | Scalar::Timestamptz,
        )
        | Cell::Enum => KeyEnc::Raw,
        _ => KeyEnc::No,
    }
}

#[derive(Clone, Copy)]
struct Group {
    head: u32,
    tail: u32,
    count: u32,
}

const NONE: u32 = u32::MAX;

/// One statement's rendered rows and keys.
pub(crate) struct NodeOut {
    cells: Vec<Cell>,
    key_encs: Vec<KeyEnc>,
    ncols: usize,
    ok: bool,
    /// The rendered rows: each an object without its closing brace.
    buf: Vec<u8>,
    ends: Vec<u32>,
    /// Per row, `nslots` (start, end) pairs into `keys`: slot 0 the row's own key,
    /// then one local key per relationship; `NONE` start = NULL (never matches).
    slots: Vec<[u32; 2]>,
    keys: Vec<u8>,
    nslots: usize,
    /// Whether this node is the whole result (a root with nothing below it): its rows
    /// are rendered in their final form into `buf`.
    direct: bool,
}

impl NodeOut {
    pub(crate) fn new(spec: &NodeSpec, statement: &Statement, direct: bool) -> NodeOut {
        let columns = statement.columns();
        let ncols = spec.names.len();
        let mut ok = columns.len() >= ncols;
        let cells: Vec<Cell> = columns.iter().map(cell_of).collect();
        if ok && cells[..ncols].contains(&Cell::Unsupported) {
            ok = false;
        }
        let key_encs: Vec<KeyEnc> = cells.iter().map(|c| key_enc(*c)).collect();
        let nslots = usize::from(!spec.own.is_empty()) + spec.rels.len();
        let key_positions = spec.own.iter().chain(spec.rels.iter().flat_map(|r| r.local.iter()));
        if key_positions.clone().any(|&p| p >= columns.len() || key_encs[p] == KeyEnc::No) {
            ok = false;
        }
        let direct = direct && spec.rels.is_empty() && spec.own.is_empty();
        let mut buf = Vec::new();
        if direct {
            buf.push(b'[');
        }
        NodeOut {
            cells,
            key_encs,
            ncols,
            ok,
            buf,
            ends: Vec::new(),
            slots: Vec::new(),
            keys: Vec::new(),
            nslots,
            direct,
        }
    }

    /// Render one row; false when the result cannot be rendered here.
    pub(crate) fn push_row(&mut self, spec: &NodeSpec, row: &Row) -> bool {
        if !self.ok {
            return false;
        }
        let out = &mut self.buf;
        if self.direct && !self.ends.is_empty() {
            out.push(b',');
        }
        out.push(b'{');
        for i in 0..self.ncols {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(&spec.names[i]);
            if !render_cell(self.cells[i], row.get_raw(i), out) {
                self.ok = false;
                return false;
            }
        }
        if self.direct {
            out.push(b'}');
        }
        if out.len() >= 0xFFFF_0000 || self.keys.len() >= 0xFFFF_0000 {
            // offsets are u32: a result this large takes the general path
            self.ok = false;
            return false;
        }
        self.ends.push(out.len() as u32);
        if self.nslots > 0 {
            if !spec.own.is_empty() {
                self.push_key(&spec.own, row);
            }
            for rel in &spec.rels {
                self.push_key(&rel.local, row);
            }
            if self.keys.len() >= 0xFFFF_0000 {
                // the key offsets are u32 as well
                self.ok = false;
                return false;
            }
        }
        true
    }

    fn push_key(&mut self, positions: &[usize], row: &Row) {
        let start = self.keys.len();
        for &p in positions {
            let Some(raw) = row.get_raw(p) else {
                self.keys.truncate(start);
                self.slots.push([NONE, NONE]);
                return;
            };
            match self.key_encs[p] {
                KeyEnc::Int => {
                    let v: i64 = match raw.len() {
                        2 => i64::from(i16::from_be_bytes([raw[0], raw[1]])),
                        4 => i64::from(i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]])),
                        8 => i64::from_be_bytes(raw.try_into().unwrap()),
                        _ => 0,
                    };
                    self.keys.extend_from_slice(&v.to_le_bytes());
                }
                _ => {
                    self.keys.extend_from_slice(&(raw.len() as u32).to_le_bytes());
                    self.keys.extend_from_slice(raw);
                }
            }
        }
        self.slots.push([start as u32, self.keys.len() as u32]);
    }

    fn rows(&self) -> usize {
        self.ends.len()
    }

    fn row_bytes(&self, r: usize) -> &[u8] {
        let start = if r == 0 { 0 } else { self.ends[r - 1] as usize };
        &self.buf[start..self.ends[r] as usize]
    }

    fn slot(&self, r: usize, s: usize) -> Option<&[u8]> {
        let [a, b] = self.slots[r * self.nslots + s];
        if a == NONE {
            None
        } else {
            Some(&self.keys[a as usize..b as usize])
        }
    }
}

struct Done {
    fin: Vec<u8>,
    ends: Vec<u32>,
    int_groups: FxMap<i64, Group>,
    byte_groups: FxMap<Vec<u8>, Group>,
    next: Vec<u32>,
    int_keyed: bool,
}

impl Done {
    fn row(&self, r: usize) -> &[u8] {
        let start = if r == 0 { 0 } else { self.ends[r - 1] as usize };
        &self.fin[start..self.ends[r] as usize]
    }

    fn group(&self, key: &[u8]) -> Option<Group> {
        if self.int_keyed {
            let v = i64::from_le_bytes(key.get(..8)?.try_into().ok()?);
            self.int_groups.get(&v).copied()
        } else {
            self.byte_groups.get(key).copied()
        }
    }
}

/// The finished result: the root's array, or `None` when something could not be
/// rendered or matched exactly (the caller runs the general path).
pub(crate) fn assemble(spec: &Spec, mut nodes: Vec<NodeOut>) -> Option<Vec<u8>> {
    if nodes.iter().any(|n| !n.ok) {
        return None;
    }
    if nodes.len() == 1 && nodes[0].direct {
        let mut buf = std::mem::take(&mut nodes[0].buf);
        buf.push(b']');
        return Some(buf);
    }
    let mut done: Vec<Option<Done>> = (0..nodes.len()).map(|_| None).collect();
    for index in (0..nodes.len()).rev() {
        let node = &nodes[index];
        let nspec = &spec.nodes[index];
        let mut fin: Vec<u8> = Vec::with_capacity(node.buf.len() + node.buf.len() / 4 + 16);
        let mut ends: Vec<u32> = Vec::with_capacity(node.rows());
        let rows = node.rows();
        if index == 0 {
            fin.push(b'[');
        }
        for r in 0..rows {
            if index == 0 && r > 0 {
                fin.push(b',');
            }
            fin.extend_from_slice(node.row_bytes(r));
            let base = usize::from(!nspec.own.is_empty());
            for (k, rel) in nspec.rels.iter().enumerate() {
                // the first member of an object with no columns has no comma before it
                let prefix = if node.ncols == 0 && k == 0 { &rel.prefix[1..] } else { &rel.prefix[..] };
                fin.extend_from_slice(prefix);
                let child = done[rel.child].as_ref()?;
                let group = node.slot(r, base + k).and_then(|key| child.group(key));
                if rel.many {
                    fin.push(b'[');
                    if let Some(g) = group {
                        let mut at = g.head;
                        let mut first = true;
                        while at != NONE {
                            if !first {
                                fin.push(b',');
                            }
                            first = false;
                            fin.extend_from_slice(child.row(at as usize));
                            at = child.next[at as usize];
                        }
                    }
                    fin.push(b']');
                } else {
                    match group {
                        None => fin.extend_from_slice(b"null"),
                        Some(g) => {
                            let pick = match spec.nodes[rel.child].kind {
                                0 | 1 => {
                                    if g.count > 1 {
                                        // the general path warns about it
                                        return None;
                                    }
                                    g.head
                                }
                                _ => g.tail,
                            };
                            fin.extend_from_slice(child.row(pick as usize));
                        }
                    }
                }
            }
            fin.push(b'}');
            if index != 0 {
                if fin.len() >= 0xFFFF_0000 {
                    // offsets are u32 and a to-one child is repeated for every parent
                    // row that points at it: a result this large takes the general path
                    return None;
                }
                ends.push(fin.len() as u32);
            }
        }
        if index == 0 {
            fin.push(b']');
            return Some(fin);
        }
        // group this node's rows by their own key
        let mut int_groups: FxMap<i64, Group> = FxMap::default();
        let mut byte_groups: FxMap<Vec<u8>, Group> = FxMap::default();
        let mut next = vec![NONE; rows];
        let int_keyed = nspec.own.len() == 1 && node.key_encs[nspec.own[0]] == KeyEnc::Int;
        for r in 0..rows {
            let Some(key) = node.slot(r, 0) else {
                continue;
            };
            let entry = if int_keyed {
                let v = i64::from_le_bytes(key[..8].try_into().ok()?);
                int_groups.entry(v)
            } else {
                // a byte key owns its bytes
                match byte_groups.get_mut(key) {
                    Some(g) => {
                        next[g.tail as usize] = r as u32;
                        g.tail = r as u32;
                        g.count += 1;
                    }
                    None => {
                        byte_groups.insert(
                            key.to_vec(),
                            Group { head: r as u32, tail: r as u32, count: 1 },
                        );
                    }
                }
                continue;
            };
            use std::collections::hash_map::Entry;
            match entry {
                Entry::Occupied(mut e) => {
                    let g = e.get_mut();
                    next[g.tail as usize] = r as u32;
                    g.tail = r as u32;
                    g.count += 1;
                }
                Entry::Vacant(e) => {
                    e.insert(Group { head: r as u32, tail: r as u32, count: 1 });
                }
            }
        }
        done[index] = Some(Done { fin, ends, int_groups, byte_groups, next, int_keyed });
    }
    None
}

/// The result string of a finished flight: the array, or the marker that tells the
/// caller to run the general path.
pub(crate) fn finish(spec: &Spec, nodes: Vec<NodeOut>) -> String {
    match assemble(spec, nodes).map(String::from_utf8) {
        Some(Ok(text)) => text,
        _ => String::from("{\"json_unsupported\":true}"),
    }
}

/// The result string of a finished documents pipeline (`Spec::parse_docs`): an array with one
/// array of row objects per statement, or the marker that tells the caller to run the general
/// path.
pub(crate) fn finish_docs(nodes: Vec<NodeOut>) -> String {
    if nodes.iter().any(|n| !n.ok) {
        return String::from("{\"json_unsupported\":true}");
    }
    let mut out = Vec::with_capacity(2 + nodes.iter().map(|n| n.buf.len() + 2).sum::<usize>());
    out.push(b'[');
    for (i, node) in nodes.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        // each statement is a root with nothing below it: its buffer is the array without `]`
        out.extend_from_slice(&node.buf);
        out.push(b']');
    }
    out.push(b']');
    String::from_utf8(out).unwrap_or_else(|_| String::from("{\"json_unsupported\":true}"))
}
