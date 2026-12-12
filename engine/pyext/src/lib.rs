//! pgflowrs_native: the engine's JSON reply -> record objects in one pass.
//!
//! A `Decoder` is made once per result shape (columns and what each needs: see the
//! `K_*` kinds) and `Decoder.loads(raw)` parses the reply envelope: every key is
//! parsed like `orjson.loads` would, except `rows` (one array per row) and `cols` (one
//! array per column, what the engine sends above a few rows), which (when the reply
//! names the shape's signature and carries no columns of its own) are built straight
//! into records of the shape's record class and stored under `records`. Anything the
//! builder does not take (a number beyond 64 bits, an unexpected cell, a converter
//! that raises, malformed JSON) makes `loads` return `None` with no error set, and
//! the caller parses the reply the pure-Python way, which raises what it raises.

use pyo3::ffi;
use pyo3::prelude::*;
use std::borrow::Cow;
use std::ffi::{c_char, c_int, c_void};
use std::mem::MaybeUninit;
use std::sync::OnceLock;

// Not in the stable ABI of every CPython this builds for (the 3.10 limited API has
// neither the buffer protocol nor `PyObject_CallOneArg`), but exported by all of
// them; `Py_buffer` has had this layout since 3.3.
extern "C" {
    fn PyObject_CallFunctionObjArgs(f: ObjFn, ...) -> ObjFn;
    fn PyObject_GetBuffer(obj: ObjFn, view: *mut PyBuf, flags: c_int) -> c_int;
    fn PyBuffer_Release(view: *mut PyBuf);
}

#[repr(C)]
struct PyBuf {
    buf: *mut c_void,
    obj: ObjFn,
    len: ffi::Py_ssize_t,
    itemsize: ffi::Py_ssize_t,
    readonly: c_int,
    ndim: c_int,
    format: *mut c_char,
    shape: *mut ffi::Py_ssize_t,
    strides: *mut ffi::Py_ssize_t,
    suboffsets: *mut ffi::Py_ssize_t,
    internal: *mut c_void,
}

const K_ANY: u8 = 0;
const K_UUID: u8 = 1;
const K_DECIMAL: u8 = 2;
const K_DATE: u8 = 3;
const K_DATETIME: u8 = 4;
const K_TIME: u8 = 5;
const K_FLOAT: u8 = 6;
const K_ENUM: u8 = 7;
const K_CALL: u8 = 8;

const MAX_DEPTH: u32 = 200;

type ObjFn = *mut ffi::PyObject;

#[repr(C)]
struct DtApi {
    date_type: *mut ffi::PyTypeObject,
    datetime_type: *mut ffi::PyTypeObject,
    time_type: *mut ffi::PyTypeObject,
    delta_type: *mut ffi::PyTypeObject,
    tzinfo_type: *mut ffi::PyTypeObject,
    utc: ObjFn,
    date_from_date: unsafe extern "C" fn(c_int, c_int, c_int, *mut ffi::PyTypeObject) -> ObjFn,
    datetime_from: unsafe extern "C" fn(
        c_int,
        c_int,
        c_int,
        c_int,
        c_int,
        c_int,
        c_int,
        ObjFn,
        *mut ffi::PyTypeObject,
    ) -> ObjFn,
    time_from:
        unsafe extern "C" fn(c_int, c_int, c_int, c_int, ObjFn, *mut ffi::PyTypeObject) -> ObjFn,
}

#[derive(Clone, Copy)]
enum LongFrom {
    Native(unsafe extern "C" fn(*const c_void, usize, c_int) -> ObjFn),
    ByteArray(unsafe extern "C" fn(*const u8, usize, c_int, c_int) -> ObjFn),
}

struct Globals {
    dt: *const DtApi,
    uuid_type: *mut ffi::PyTypeObject,
    int_off: usize,
    safe_off: usize,
    safe: ObjFn,
    long_from: LongFrom,
    /// Where a tuple keeps its first item and, when it caches its hash (3.14+), the
    /// cache: measured on the running interpreter by `tuple_layout`.
    item_off: usize,
    hash_off: Option<usize>,
}
unsafe impl Send for Globals {}
unsafe impl Sync for Globals {}

static GLOBALS: OnceLock<Globals> = OnceLock::new();

struct Col {
    kind: u8,
    obj: Option<Py<PyAny>>,
    fb: Option<Py<PyAny>>,
    labels: Vec<(Box<[u8]>, Py<PyAny>)>,
}

#[pyclass(frozen)]
struct Decoder {
    sig: i128,
    record: Py<PyAny>,
    cols: Vec<Col>,
}

type R<T> = Result<T, ()>;

/// An owned reference released on drop unless taken.
struct Own(ObjFn);
impl Own {
    fn new(p: ObjFn) -> R<Own> {
        if p.is_null() {
            Err(())
        } else {
            Ok(Own(p))
        }
    }
    fn take(mut self) -> ObjFn {
        let p = self.0;
        self.0 = std::ptr::null_mut();
        p
    }
}
impl Drop for Own {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::Py_DecRef(self.0) }
        }
    }
}

/// Owned references collected before they go into a container.
struct Refs(Vec<ObjFn>);
impl Refs {
    fn clear(&mut self) {
        self.0.clear();
    }

    /// Append, failing instead of aborting the process when memory runs out.
    #[inline]
    fn push(&mut self, p: ObjFn) -> R<()> {
        if self.0.len() == self.0.capacity() && self.0.try_reserve(self.0.len().max(16)).is_err() {
            unsafe { ffi::Py_DecRef(p) };
            return Err(());
        }
        self.0.push(p);
        Ok(())
    }
}
impl Drop for Refs {
    fn drop(&mut self) {
        for &p in &self.0 {
            unsafe { ffi::Py_DecRef(p) }
        }
    }
}

/// A float object (an error, not a null item, when memory is out).
#[inline]
unsafe fn float(f: f64) -> R<ObjFn> {
    let p = ffi::PyFloat_FromDouble(f);
    if p.is_null() {
        Err(())
    } else {
        Ok(p)
    }
}

/// A record (an instance of a tuple subclass without fields of its own) with `n`
/// empty item slots and the address of the first slot. The caller fills every slot
/// at once, before anything can run Python code or reach the record.
#[inline]
unsafe fn new_record(record: *mut ffi::PyTypeObject, n: usize, g: &Globals) -> R<(ObjFn, *mut ObjFn)> {
    let rec = ffi::PyType_GenericAlloc(record, n as ffi::Py_ssize_t);
    if rec.is_null() {
        return Err(());
    }
    let base = rec as *mut u8;
    if let Some(off) = g.hash_off {
        *(base.add(off) as *mut ffi::Py_hash_t) = -1;
    }
    Ok((rec, base.add(g.item_off) as *mut ObjFn))
}

#[inline]
unsafe fn none() -> ObjFn {
    let n = ffi::Py_None();
    ffi::Py_IncRef(n);
    n
}

#[inline]
unsafe fn new_str(s: &[u8]) -> R<ObjFn> {
    let p = ffi::PyUnicode_FromStringAndSize(s.as_ptr() as *const c_char, s.len() as ffi::Py_ssize_t);
    if p.is_null() {
        Err(())
    } else {
        Ok(p)
    }
}

#[inline]
fn digit(b: u8) -> Option<u32> {
    let d = b.wrapping_sub(b'0');
    if d < 10 {
        Some(d as u32)
    } else {
        None
    }
}

#[inline]
fn num(s: &[u8]) -> Option<i32> {
    let mut v = 0u32;
    for &b in s {
        v = v * 10 + digit(b)?;
    }
    Some(v as i32)
}

#[inline]
fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn hex16(s: &[u8]) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = (hex(s[2 * i])? << 4) | hex(s[2 * i + 1])?;
    }
    Some(out)
}

/// `(year, month, day)` of `YYYY-MM-DD`.
fn parse_date(s: &[u8]) -> Option<(i32, i32, i32)> {
    if s.len() != 10 || s[4] != b'-' || s[7] != b'-' {
        return None;
    }
    Some((num(&s[0..4])?, num(&s[5..7])?, num(&s[8..10])?))
}

/// `(hour, minute, second, microsecond, rest)` of `HH:MM:SS[.f]`.
fn parse_clock(s: &[u8]) -> Option<(i32, i32, i32, i32, usize)> {
    if s.len() < 8 || s[2] != b':' || s[5] != b':' {
        return None;
    }
    let (h, m, sec) = (num(&s[0..2])?, num(&s[3..5])?, num(&s[6..8])?);
    let mut p = 8;
    let mut us = 0i32;
    if s.get(p) == Some(&b'.') {
        p += 1;
        let start = p;
        while p < s.len() {
            match digit(s[p]) {
                Some(d) => {
                    us = us * 10 + d as i32;
                    if p - start >= 6 {
                        return None;
                    }
                    p += 1;
                }
                None => break,
            }
        }
        let n = p - start;
        if n == 0 || n > 6 {
            return None;
        }
        for _ in n..6 {
            us *= 10;
        }
    }
    Some((h, m, sec, us, p))
}

struct Ps<'a> {
    b: &'a [u8],
    i: usize,
    depth: u32,
}

impl<'a> Ps<'a> {
    #[inline]
    fn peek(&self) -> Option<u8> {
        self.b.get(self.i).copied()
    }

    #[inline]
    fn ws(&mut self) {
        while let Some(c) = self.peek() {
            if c == b' ' || c == b'\n' || c == b'\t' || c == b'\r' {
                self.i += 1;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn eat(&mut self, c: u8) -> R<()> {
        if self.peek() == Some(c) {
            self.i += 1;
            Ok(())
        } else {
            Err(())
        }
    }

    fn lit(&mut self, s: &[u8]) -> R<()> {
        if self.b.get(self.i..).is_some_and(|r| r.starts_with(s)) {
            self.i += s.len();
            Ok(())
        } else {
            Err(())
        }
    }

    /// The bytes of the string at the cursor (an opening quote), unescaped.
    fn str_bytes(&mut self) -> R<Cow<'a, [u8]>> {
        self.eat(b'"')?;
        let start = self.i;
        let rest = &self.b[self.i..];
        match rest.iter().position(|&c| c == b'"' || c == b'\\' || c < 0x20) {
            None => return Err(()),
            Some(p) => {
                self.i += p;
                match self.b[self.i] {
                    b'"' => {
                        let s = &self.b[start..self.i];
                        self.i += 1;
                        return Ok(Cow::Borrowed(s));
                    }
                    // a control character must be escaped, as in every JSON parser
                    0..=0x1f => return Err(()),
                    _ => {}
                }
            }
        }
        let mut out = self.b[start..self.i].to_vec();
        loop {
            let c = *self.b.get(self.i).ok_or(())?;
            match c {
                b'"' => {
                    self.i += 1;
                    return Ok(Cow::Owned(out));
                }
                b'\\' => {
                    self.i += 1;
                    let e = *self.b.get(self.i).ok_or(())?;
                    self.i += 1;
                    match e {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let hi = self.hex4()?;
                            let cp = if (0xD800..0xDC00).contains(&hi) {
                                self.lit(b"\\u")?;
                                let lo = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&lo) {
                                    return Err(());
                                }
                                0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
                            } else if (0xDC00..0xE000).contains(&hi) {
                                return Err(());
                            } else {
                                hi
                            };
                            let ch = char::from_u32(cp).ok_or(())?;
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err(()),
                    }
                }
                0..=0x1f => return Err(()),
                _ => {
                    // copy the run up to the next quote, backslash or control character
                    let rest = &self.b[self.i..];
                    let n = rest
                        .iter()
                        .position(|&c| c == b'"' || c == b'\\' || c < 0x20)
                        .ok_or(())?;
                    out.extend_from_slice(&rest[..n]);
                    self.i += n;
                }
            }
        }
    }

    fn hex4(&mut self) -> R<u32> {
        let s = self.b.get(self.i..self.i + 4).ok_or(())?;
        let mut v = 0u32;
        for &c in s {
            v = (v << 4) | hex(c).ok_or(())? as u32;
        }
        self.i += 4;
        Ok(v)
    }

    unsafe fn number(&mut self) -> R<ObjFn> {
        let start = self.i;
        let mut neg = false;
        if self.peek() == Some(b'-') {
            neg = true;
            self.i += 1;
            if self.b.get(self.i..).is_some_and(|r| r.starts_with(b"Infinity")) {
                self.i += 8;
                return float(f64::NEG_INFINITY);
            }
        }
        // -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?  (as in every JSON parser)
        let digits = self.i;
        match self.peek() {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            _ => return Err(()),
        }
        let int_end = self.i;
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.i += 1;
            let at = self.i;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
            if self.i == at {
                return Err(());
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.i += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.i += 1;
            }
            let at = self.i;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
            if self.i == at {
                return Err(());
            }
        }
        if !is_float {
            let d = &self.b[digits..int_end];
            if d.len() > 20 {
                return Err(());
            }
            let mut v: u64 = 0;
            for &c in d {
                v = v.checked_mul(10).ok_or(())?.checked_add((c - b'0') as u64).ok_or(())?;
            }
            let p = if neg {
                if v > (1u64 << 63) {
                    return Err(());
                }
                ffi::PyLong_FromLongLong((v as i128).wrapping_neg() as i64)
            } else if v <= i64::MAX as u64 {
                ffi::PyLong_FromLongLong(v as i64)
            } else {
                ffi::PyLong_FromUnsignedLongLong(v)
            };
            return if p.is_null() { Err(()) } else { Ok(p) };
        }
        let text = std::str::from_utf8_unchecked(&self.b[start..self.i]);
        let f: f64 = text.parse().map_err(|_| ())?;
        float(f)
    }

    unsafe fn any(&mut self) -> R<ObjFn> {
        self.ws();
        match self.peek().ok_or(())? {
            b'"' => {
                let s = self.str_bytes()?;
                new_str(&s)
            }
            b'{' => self.object(),
            b'[' => self.array(),
            b't' => {
                self.lit(b"true")?;
                let p = ffi::Py_True();
                ffi::Py_IncRef(p);
                Ok(p)
            }
            b'f' => {
                self.lit(b"false")?;
                let p = ffi::Py_False();
                ffi::Py_IncRef(p);
                Ok(p)
            }
            b'n' => {
                self.lit(b"null")?;
                Ok(none())
            }
            b'N' => {
                self.lit(b"NaN")?;
                float(f64::NAN)
            }
            b'I' => {
                self.lit(b"Infinity")?;
                float(f64::INFINITY)
            }
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(()),
        }
    }

    unsafe fn object(&mut self) -> R<ObjFn> {
        if self.depth >= MAX_DEPTH {
            return Err(());
        }
        self.depth += 1;
        self.eat(b'{')?;
        let dict = Own::new(ffi::PyDict_New())?;
        self.ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            self.depth -= 1;
            return Ok(dict.take());
        }
        loop {
            self.ws();
            let key = self.str_bytes()?;
            let key = Own::new(new_str(&key)?)?;
            self.ws();
            self.eat(b':')?;
            let value = Own::new(self.any()?)?;
            if ffi::PyDict_SetItem(dict.0, key.0, value.0) != 0 {
                return Err(());
            }
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
        self.depth -= 1;
        Ok(dict.take())
    }

    unsafe fn array(&mut self) -> R<ObjFn> {
        if self.depth >= MAX_DEPTH {
            return Err(());
        }
        self.depth += 1;
        self.eat(b'[')?;
        let mut items = Refs(Vec::new());
        self.ws();
        if self.peek() == Some(b']') {
            self.i += 1;
        } else {
            loop {
                let v = self.any()?;
                items.push(v)?;
                self.ws();
                match self.peek() {
                    Some(b',') => self.i += 1,
                    Some(b']') => {
                        self.i += 1;
                        break;
                    }
                    _ => return Err(()),
                }
            }
        }
        self.depth -= 1;
        list_of(&mut items)
    }

    unsafe fn call(&self, f: Option<&Py<PyAny>>, arg: ObjFn) -> R<ObjFn> {
        let f = f.ok_or(())?;
        let r = PyObject_CallFunctionObjArgs(f.as_ptr(), arg, std::ptr::null_mut::<ffi::PyObject>());
        if r.is_null() {
            Err(())
        } else {
            Ok(r)
        }
    }

    /// The string `s` of a column that has a fallback converter.
    unsafe fn fallback(&self, col: &Col, s: &[u8]) -> R<ObjFn> {
        let text = Own::new(new_str(s)?)?;
        self.call(col.fb.as_ref(), text.0)
    }

    unsafe fn cell(&mut self, col: &Col, g: &Globals) -> R<ObjFn> {
        self.ws();
        let c = self.peek().ok_or(())?;
        if c == b'n' {
            self.lit(b"null")?;
            if col.kind == K_CALL {
                let n = Own::new(none())?;
                return self.call(col.obj.as_ref(), n.0);
            }
            return Ok(none());
        }
        match col.kind {
            K_ANY => self.any(),
            K_UUID => {
                if c != b'"' {
                    return self.any();
                }
                let s = self.str_bytes()?;
                match hex16(&s) {
                    Some(bytes) => make_uuid(g, &bytes),
                    None => self.fallback(col, &s),
                }
            }
            K_DECIMAL => {
                if c != b'"' {
                    return self.any();
                }
                let s = self.str_bytes()?;
                let text = Own::new(new_str(&s)?)?;
                self.call(col.obj.as_ref(), text.0)
            }
            K_DATE => {
                if c != b'"' {
                    return self.any();
                }
                let s = self.str_bytes()?;
                match parse_date(&s) {
                    Some((y, m, d)) => {
                        let api = &*g.dt;
                        let p = (api.date_from_date)(y, m, d, api.date_type);
                        if p.is_null() {
                            Err(())
                        } else {
                            Ok(p)
                        }
                    }
                    None => self.fallback(col, &s),
                }
            }
            K_TIME => {
                if c != b'"' {
                    return self.any();
                }
                let s = self.str_bytes()?;
                match parse_clock(&s) {
                    Some((h, m, sec, us, end)) if end == s.len() => {
                        let api = &*g.dt;
                        let p = (api.time_from)(h, m, sec, us, ffi::Py_None(), api.time_type);
                        if p.is_null() {
                            Err(())
                        } else {
                            Ok(p)
                        }
                    }
                    _ => self.fallback(col, &s),
                }
            }
            K_DATETIME => {
                if c != b'"' {
                    return self.any();
                }
                let s = self.str_bytes()?;
                if s.len() >= 19 && s[10] == b'T' {
                    if let (Some((y, mo, d)), Some((h, mi, sec, us, end))) =
                        (parse_date(&s[..10]), parse_clock(&s[11..]))
                    {
                        let end = 11 + end;
                        let tz = if end == s.len() {
                            Some(false)
                        } else if end + 1 == s.len() && s[end] == b'Z' {
                            Some(true)
                        } else {
                            None
                        };
                        if let Some(utc) = tz {
                            let api = &*g.dt;
                            let tzinfo = if utc { api.utc } else { ffi::Py_None() };
                            let p = (api.datetime_from)(
                                y,
                                mo,
                                d,
                                h,
                                mi,
                                sec,
                                us,
                                tzinfo,
                                api.datetime_type,
                            );
                            return if p.is_null() { Err(()) } else { Ok(p) };
                        }
                    }
                }
                self.fallback(col, &s)
            }
            K_FLOAT => {
                let v = Own::new(self.any()?)?;
                if ffi::Py_TYPE(v.0) == std::ptr::addr_of_mut!(ffi::PyFloat_Type) {
                    return Ok(v.take());
                }
                let f = ffi::PyNumber_Float(v.0);
                if f.is_null() {
                    Err(())
                } else {
                    Ok(f)
                }
            }
            K_ENUM => {
                if c != b'"' {
                    return Err(());
                }
                let s = self.str_bytes()?;
                for (label, member) in &col.labels {
                    if **label == *s {
                        let p = member.as_ptr();
                        ffi::Py_IncRef(p);
                        return Ok(p);
                    }
                }
                Err(())
            }
            K_CALL => {
                let v = Own::new(self.any()?)?;
                self.call(col.obj.as_ref(), v.0)
            }
            _ => Err(()),
        }
    }

    unsafe fn rows(&mut self, dec: &Decoder, record: *mut ffi::PyTypeObject, g: &Globals) -> R<ObjFn> {
        self.eat(b'[')?;
        let n = dec.cols.len();
        let mut recs = Refs(Vec::new());
        self.ws();
        if self.peek() == Some(b']') {
            self.i += 1;
            return list_of(&mut recs);
        }
        let mut cells = Refs(Vec::with_capacity(n));
        loop {
            self.ws();
            self.eat(b'[')?;
            for (k, col) in dec.cols.iter().enumerate() {
                if k > 0 {
                    self.ws();
                    self.eat(b',')?;
                }
                let v = self.cell(col, g)?;
                cells.push(v)?;
            }
            self.ws();
            self.eat(b']')?;
            let (rec, items) = new_record(record, n, g)?;
            for (k, &v) in cells.0.iter().enumerate() {
                *items.add(k) = v;
            }
            cells.clear();
            recs.push(rec)?;
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
        list_of(&mut recs)
    }

    /// The columnar form of the rows, `[[c0 of every row],[c1 ...],...]`: the cells are
    /// parsed column by column (the converter of a column is chosen once per column)
    /// and kept apart from the records until every column is in, so no record is
    /// ever visible with an empty slot.
    unsafe fn cols(&mut self, dec: &Decoder, record: *mut ffi::PyTypeObject, g: &Globals) -> R<ObjFn> {
        self.eat(b'[')?;
        let n = dec.cols.len();
        if n == 0 {
            return Err(());
        }
        let mut cells = Refs(Vec::new());
        let mut rows = 0usize;
        for (k, col) in dec.cols.iter().enumerate() {
            if k > 0 {
                self.ws();
                self.eat(b',')?;
            }
            self.ws();
            self.eat(b'[')?;
            let before = cells.0.len();
            self.ws();
            if self.peek() == Some(b']') {
                self.i += 1;
            } else {
                loop {
                    let v = self.cell(col, g)?;
                    cells.push(v)?;
                    self.ws();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            break;
                        }
                        _ => return Err(()),
                    }
                }
            }
            let got = cells.0.len() - before;
            if k == 0 {
                rows = got;
                // every other column has as many cells, each at least a byte and a
                // separator in what is left: a count that cannot be is not trusted
                let rest = rows.checked_mul(n - 1).ok_or(())?;
                if rest > self.b.len() - self.i {
                    return Err(());
                }
                cells.0.try_reserve(rest).map_err(|_| ())?;
            } else if got != rows {
                return Err(());
            }
        }
        self.ws();
        self.eat(b']')?;
        let mut recs = Refs(Vec::new());
        recs.0.try_reserve_exact(rows).map_err(|_| ())?;
        for j in 0..rows {
            let (rec, items) = new_record(record, n, g)?;
            for k in 0..n {
                // the record takes over the cell's reference
                let slot = cells.0.get_unchecked_mut(k * rows + j);
                *items.add(k) = std::mem::replace(slot, std::ptr::null_mut());
            }
            recs.push(rec)?;
        }
        cells.clear();
        list_of(&mut recs)
    }

    unsafe fn top(&mut self, dec: &Decoder, g: &Globals) -> R<ObjFn> {
        self.ws();
        if self.peek() != Some(b'{') {
            let v = Own::new(self.any()?)?;
            self.ws();
            if self.i != self.b.len() {
                return Err(());
            }
            return Ok(v.take());
        }
        self.i += 1;
        let dict = Own::new(ffi::PyDict_New())?;
        let record = dec.record.as_ptr() as *mut ffi::PyTypeObject;
        let mut sig_ok = false;
        let mut columns = false;
        self.ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
        } else {
            loop {
                self.ws();
                let key = self.str_bytes()?;
                self.ws();
                self.eat(b':')?;
                let (name, value): (&[u8], Own) = match &*key {
                    b"rows" if sig_ok && !columns => {
                        self.ws();
                        (b"records", Own::new(self.rows(dec, record, g)?)?)
                    }
                    b"cols" if sig_ok && !columns => {
                        self.ws();
                        (b"records", Own::new(self.cols(dec, record, g)?)?)
                    }
                    b"sig" => {
                        self.ws();
                        let start = self.i;
                        let v = Own::new(self.any()?)?;
                        let token = std::str::from_utf8(&self.b[start..self.i]).map_err(|_| ())?;
                        sig_ok = token.parse::<i128>().is_ok_and(|t| t == dec.sig);
                        (b"sig", v)
                    }
                    b"columns" => {
                        columns = true;
                        (b"columns", Own::new(self.any()?)?)
                    }
                    other => (other, Own::new(self.any()?)?),
                };
                let k = Own::new(new_str(name)?)?;
                if ffi::PyDict_SetItem(dict.0, k.0, value.0) != 0 {
                    return Err(());
                }
                self.ws();
                match self.peek() {
                    Some(b',') => self.i += 1,
                    Some(b'}') => {
                        self.i += 1;
                        break;
                    }
                    _ => return Err(()),
                }
            }
        }
        self.ws();
        if self.i != self.b.len() {
            return Err(());
        }
        Ok(dict.take())
    }
}

unsafe fn list_of(items: &mut Refs) -> R<ObjFn> {
    let list = Own::new(ffi::PyList_New(items.0.len() as ffi::Py_ssize_t))?;
    for (k, &p) in items.0.iter().enumerate() {
        ffi::PyList_SetItem(list.0, k as ffi::Py_ssize_t, p);
    }
    items.clear();
    Ok(list.take())
}

unsafe fn make_uuid(g: &Globals, bytes: &[u8; 16]) -> R<ObjFn> {
    let int = match g.long_from {
        LongFrom::Native(f) => f(bytes.as_ptr() as *const c_void, 16, 4),
        LongFrom::ByteArray(f) => f(bytes.as_ptr(), 16, 0, 0),
    };
    if int.is_null() {
        return Err(());
    }
    let obj = ffi::PyType_GenericAlloc(g.uuid_type, 0);
    if obj.is_null() {
        ffi::Py_DecRef(int);
        return Err(());
    }
    ffi::Py_IncRef(g.safe);
    *((obj as *mut u8).add(g.int_off) as *mut ObjFn) = int;
    *((obj as *mut u8).add(g.safe_off) as *mut ObjFn) = g.safe;
    Ok(obj)
}

#[pymethods]
impl Decoder {
    #[new]
    fn new(
        py: Python<'_>,
        sig: i128,
        record: Bound<'_, PyAny>,
        specs: Vec<(u8, Option<Py<PyAny>>, Option<Py<PyAny>>)>,
    ) -> PyResult<Decoder> {
        check_record(&record)?;
        let mut cols = Vec::with_capacity(specs.len());
        for (kind, obj, fb) in specs {
            let mut labels = Vec::new();
            if kind == K_ENUM {
                let dict = obj
                    .as_ref()
                    .ok_or_else(|| pyo3::exceptions::PyValueError::new_err("enum without labels"))?
                    .bind(py)
                    .cast::<pyo3::types::PyDict>()?
                    .clone();
                for (k, v) in dict.iter() {
                    // a key that is not a string (None) never matches a cell: it misses
                    if let Ok(label) = k.extract::<String>() {
                        labels.push((label.into_bytes().into_boxed_slice(), v.unbind()));
                    }
                }
            }
            cols.push(Col {
                kind,
                obj,
                fb,
                labels,
            });
        }
        Ok(Decoder {
            sig,
            record: record.unbind(),
            cols,
        })
    }

    /// The parsed envelope, `records` built for the shape; `None` when the pure-Python
    /// route has to parse this reply. A `BaseException` that is not an `Exception` (a
    /// `KeyboardInterrupt` raised in a converter, say) propagates.
    fn loads(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let Some(g) = GLOBALS.get() else {
            return Ok(py.None());
        };
        unsafe {
            let mut view = MaybeUninit::<PyBuf>::zeroed();
            if PyObject_GetBuffer(data.as_ptr(), view.as_mut_ptr(), 0) != 0 {
                ffi::PyErr_Clear();
                return Ok(py.None());
            }
            let mut view = view.assume_init();
            let bytes: &[u8] = if view.buf.is_null() || view.len <= 0 {
                &[]
            } else {
                std::slice::from_raw_parts(view.buf as *const u8, view.len as usize)
            };
            let mut ps = Ps {
                b: bytes,
                i: 0,
                depth: 0,
            };
            let result = ps.top(self, g);
            PyBuffer_Release(&mut view);
            match result {
                Ok(p) => Ok(Bound::from_owned_ptr(py, p).unbind()),
                Err(()) => {
                    if !ffi::PyErr_Occurred().is_null()
                        && ffi::PyErr_ExceptionMatches(ffi::PyExc_Exception) == 0
                    {
                        return Err(PyErr::fetch(py));
                    }
                    ffi::PyErr_Clear();
                    Ok(py.None())
                }
            }
        }
    }
}

/// A record class the builder may allocate through `PyType_GenericAlloc` and fill by
/// address: a subclass of `tuple` that adds no slot, dict or weakref (a namedtuple).
fn check_record(record: &Bound<'_, PyAny>) -> PyResult<()> {
    let bad = |why: &str| pyo3::exceptions::PyTypeError::new_err(format!("record class {why}"));
    let py = record.py();
    let tuple = py.get_type::<pyo3::types::PyTuple>();
    let Ok(class) = record.cast::<pyo3::types::PyType>() else {
        return Err(bad("must be a class"));
    };
    if !class.is_subclass(&tuple)? {
        return Err(bad("must be a tuple subclass"));
    }
    for attr in ["__basicsize__", "__itemsize__"] {
        if class.getattr(attr)?.extract::<isize>()? != tuple.getattr(attr)?.extract::<isize>()? {
            return Err(bad("must add no slot to tuple"));
        }
    }
    for attr in ["__dictoffset__", "__weakrefoffset__"] {
        if class.getattr(attr)?.extract::<isize>()? != 0 {
            return Err(bad("must have no __dict__ or __weakref__"));
        }
    }
    Ok(())
}

/// Where `tuple` keeps its items on this interpreter (and its cached hash, which
/// 3.14 added in front of them): the offset the type table reports, confirmed by
/// reading back through the interpreter's own accessors what was written there.
/// None for any other layout (a free-threaded build, an unknown future one).
unsafe fn tuple_layout() -> Option<(usize, Option<usize>)> {
    let tuple = std::ptr::addr_of_mut!(ffi::PyTuple_Type);
    let basic = {
        let v = Own::new(ffi::PyObject_GetAttrString(tuple as ObjFn, c"__basicsize__".as_ptr())).ok()?;
        ffi::PyLong_AsSsize_t(v.0)
    };
    if basic != 24 && basic != 32 {
        ffi::PyErr_Clear();
        return None;
    }
    let item_off = basic as usize;
    let hash_off = if item_off == 32 { Some(24) } else { None };
    let a = Own::new(ffi::PyLong_FromLongLong(0x5eed_0000_0000_0003)).ok()?;
    let b = Own::new(ffi::PyLong_FromLongLong(0x5eed_0000_0000_0004)).ok()?;
    let probe = Own::new(ffi::PyType_GenericAlloc(tuple, 2)).ok()?;
    let base = probe.0 as *mut u8;
    if let Some(off) = hash_off {
        *(base.add(off) as *mut ffi::Py_hash_t) = -1;
    }
    ffi::Py_IncRef(a.0);
    ffi::Py_IncRef(b.0);
    *(base.add(item_off) as *mut ObjFn) = a.0;
    *(base.add(item_off + 8) as *mut ObjFn) = b.0;
    let reference = Own::new(ffi::PyTuple_Pack(2, a.0, b.0)).ok()?;
    let sound = ffi::PyTuple_Size(probe.0) == 2
        && ffi::PyTuple_GetItem(probe.0, 0) == a.0
        && ffi::PyTuple_GetItem(probe.0, 1) == b.0
        && ffi::PyObject_Hash(probe.0) == ffi::PyObject_Hash(reference.0)
        && ffi::PyObject_RichCompareBool(probe.0, reference.0, ffi::Py_EQ) == 1;
    if !sound {
        ffi::PyErr_Clear();
        return None;
    }
    Some((item_off, hash_off))
}

/// Find where `uuid.UUID` keeps its two slots: set sentinels through the attribute
/// protocol and look for them in the instance's memory.
unsafe fn uuid_offsets(uuid_type: *mut ffi::PyTypeObject) -> Option<(usize, usize)> {
    let obj = Own::new(ffi::PyType_GenericAlloc(uuid_type, 0)).ok()?;
    let a = Own::new(ffi::PyLong_FromLongLong(0x5eed_0000_0000_0001)).ok()?;
    let b = Own::new(ffi::PyLong_FromLongLong(0x5eed_0000_0000_0002)).ok()?;
    // UUID.__setattr__ refuses: go through the slot descriptors directly
    let n_int = Own::new(ffi::PyUnicode_FromString(c"int".as_ptr())).ok()?;
    let n_safe = Own::new(ffi::PyUnicode_FromString(c"is_safe".as_ptr())).ok()?;
    if ffi::PyObject_GenericSetAttr(obj.0, n_int.0, a.0) != 0
        || ffi::PyObject_GenericSetAttr(obj.0, n_safe.0, b.0) != 0
    {
        ffi::PyErr_Clear();
        return None;
    }
    let basic = {
        let v = Own::new(ffi::PyObject_GetAttrString(
            uuid_type as ObjFn,
            c"__basicsize__".as_ptr(),
        ))
        .ok()?;
        ffi::PyLong_AsSsize_t(v.0)
    };
    if !(24..=256).contains(&basic) {
        ffi::PyErr_Clear();
        return None;
    }
    let basic = basic as usize;
    let mut int_off = None;
    let mut safe_off = None;
    let mut off = 16;
    while off + 8 <= basic {
        let word = *((obj.0 as *const u8).add(off) as *const ObjFn);
        if word == a.0 {
            int_off = Some(off);
        } else if word == b.0 {
            safe_off = Some(off);
        }
        off += 8;
    }
    match (int_off, safe_off) {
        (Some(i), Some(s)) if i != s => Some((i, s)),
        _ => None,
    }
}

/// Prepare the module-wide state; False when this interpreter's object layouts are
/// not the ones the builder knows (the caller then keeps the pure-Python route), or
/// when it was already prepared for another `uuid.UUID` (another interpreter).
#[pyfunction]
fn init(uuid_type: Bound<'_, PyAny>, safe_unknown: Bound<'_, PyAny>) -> bool {
    let uuid_ptr = uuid_type.as_ptr() as *mut ffi::PyTypeObject;
    if !uuid_type.is_instance_of::<pyo3::types::PyType>() {
        return false;
    }
    if let Some(g) = GLOBALS.get() {
        return g.uuid_type == uuid_ptr && g.safe == safe_unknown.as_ptr();
    }
    unsafe {
        let capsule = ffi::PyCapsule_Import(c"datetime.datetime_CAPI".as_ptr(), 0);
        if capsule.is_null() {
            ffi::PyErr_Clear();
            return false;
        }
        let dt = capsule as *const DtApi;
        let Some((item_off, hash_off)) = tuple_layout() else {
            return false;
        };
        let Some((int_off, safe_off)) = uuid_offsets(uuid_ptr) else {
            return false;
        };
        let native = libc::dlsym(libc::RTLD_DEFAULT, c"PyLong_FromNativeBytes".as_ptr());
        let long_from = if !native.is_null() {
            LongFrom::Native(std::mem::transmute::<
                *mut c_void,
                unsafe extern "C" fn(*const c_void, usize, c_int) -> ObjFn,
            >(native))
        } else {
            let old = libc::dlsym(libc::RTLD_DEFAULT, c"_PyLong_FromByteArray".as_ptr());
            if old.is_null() {
                return false;
            }
            LongFrom::ByteArray(std::mem::transmute::<
                *mut c_void,
                unsafe extern "C" fn(*const u8, usize, c_int, c_int) -> ObjFn,
            >(old))
        };
        let safe = safe_unknown.as_ptr();
        ffi::Py_IncRef(safe);
        let _ = GLOBALS.set(Globals {
            dt,
            uuid_type: uuid_ptr,
            int_off,
            safe_off,
            safe,
            long_from,
            item_off,
            hash_off,
        });
    }
    true
}

#[pymodule(gil_used = true)]
fn pgflowrs_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(init, m)?)?;
    m.add_class::<Decoder>()?;
    m.add("KINDS", (K_ANY, K_UUID, K_DECIMAL, K_DATE, K_DATETIME, K_TIME, K_FLOAT, K_ENUM, K_CALL))?;
    Ok(())
}
