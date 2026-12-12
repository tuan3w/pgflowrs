//! The canonical serializer: a hydrated row value -> canonical JSON bytes.
//!
//! This must match the oracle's `canon.py` byte-for-byte. serde_json's f64
//! output uses Ryu (`1e18`, `1e-7`), but Python's `repr` uses `1e+18`, `1e-07`.
//! The only way to guarantee byte-equality is to serialize floats ourselves.
//! We therefore hand-roll the JSON writer (it is small: objects, arrays, strings,
//! numbers, bools, null) and emit Python-repr floats and Python-isoformat
//! datetimes. Everything else (ints, strings, bools, null) serde_json would
//! render identically, so we only special-case floats and the datetime string
//! (which is already a JSON string by the time it reaches here).

use serde_json::{Map, Value};
use std::fmt::Write as _;

#[derive(Debug)]
pub struct CanonError(String);

impl std::fmt::Display for CanonError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Canonical JSON bytes for a hydrated value (compact, preserve key order).
/// Floats are rendered with Python's `repr`; strings escaped per JSON (the
/// oracle uses `ensure_ascii=False`, so non-ASCII passes through as UTF-8).
pub fn canonical_bytes(value: &Value) -> Result<String, CanonError> {
    let mut out = String::new();
    write_value(&mut out, value)?;
    Ok(out)
}

fn write_value(out: &mut String, value: &Value) -> Result<(), CanonError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            // Integers and floats both arrive as Number. Distinguish: an f64 that
            // is integral and small enough that the oracle would have it as an int
            // never reaches here (the oracle emits int as int). A float column is
            // always an f64. We render any Number that is not a bare integer with
            // Python repr; a Number that serde parsed from an integer literal is
            // rendered as-is.
            if let Some(i) = n.as_i64() {
                write!(out, "{i}").unwrap();
            } else if let Some(u) = n.as_u64() {
                write!(out, "{u}").unwrap();
            } else {
                let f = n.as_f64().ok_or_else(|| CanonError("bad number".into()))?;
                out.push_str(&python_float_repr(f));
            }
        }
        Value::String(s) => write_json_string(out, s),
        Value::Array(a) => {
            out.push('[');
            for (i, item) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, item)?;
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, v)) in m.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_string(out, k);
                out.push(':');
                write_value(out, v)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// JSON string escaping matching Python's `json.dumps(ensure_ascii=False)`:
/// `"` `\\` and control chars escaped; everything else (including non-ASCII)
/// passes through as UTF-8. Python escapes `"` `\` and C0 controls; `/` is NOT
/// escaped; non-ASCII is NOT escaped.
fn write_json_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                write!(out, "\\u{:04x}", c as u32).unwrap();
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Python's `repr(float)`: shortest round-trip with Python's exponent rules.
/// Python uses scientific notation when the decimal exponent is < -4 or >= 16.
pub fn python_float_repr(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 {
            "inf".to_string()
        } else {
            "-inf".to_string()
        };
    }
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0.0".to_string()
        } else {
            "0.0".to_string()
        };
    }
    let abs = f.abs();
    if abs >= 1e16 || abs < 1e-4 {
        return python_scientific(f);
    }
    // Rust `{}` gives shortest round-trip and its digits match Python repr, but
    // Rust drops the `.0` of an integral float (`21.0` -> "21") where Python keeps
    // it (`repr(21.0)` -> "21.0"). Append it back so the bytes match the oracle.
    let mut buf = String::new();
    write!(buf, "{f}").unwrap();
    if !buf.contains('.') && !buf.contains(['e', 'E']) {
        buf.push_str(".0");
    }
    buf
}

fn python_scientific(f: f64) -> String {
    // Rust `{e}`: [-]d[.ddd]e[sign]XX. Python: [-]d[.ddd]e[sign]XX with >=2
    // exponent digits and an explicit sign.
    let mut buf = String::new();
    write!(buf, "{f:e}").unwrap();
    if let Some(pos) = buf.find(['e', 'E']) {
        let (mant, exp) = buf.split_at(pos);
        let exp_str = &exp[1..];
        let (esign, digits) = if let Some(rest) = exp_str.strip_prefix('-') {
            ("-", rest)
        } else if let Some(rest) = exp_str.strip_prefix('+') {
            ("+", rest)
        } else {
            ("+", exp_str)
        };
        let digits = if digits.len() < 2 {
            format!("0{digits}")
        } else {
            digits.to_string()
        };
        format!("{mant}e{esign}{digits}")
    } else {
        buf
    }
}

/// Build an empty ordered map (serde_json preserve_order keeps insertion order).
pub fn obj() -> Map<String, Value> {
    Map::new()
}
