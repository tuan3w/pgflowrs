//! A scripted PostgreSQL backend and a driver for the `ffi_conn_*` C interface, for tests
//! that need no server: `FakeServer` answers the frontend messages the engine writes
//! (Parse / Describe / Bind / Execute / Sync / Close / simple Query) from a per-statement
//! script, `Conn` shuttles bytes between it and a connection opened with `ffi_conn_open`,
//! through the plain entries (`ffi_conn_out` / `ffi_conn_feed` / `ffi_conn_result`) or the
//! combined ones (`ffi_conn_submit_io` / `ffi_conn_feed_io`), and `enc` builds the binary
//! wire form of the types the engine moves in binary.
#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::ffi::CString;

use crate::common::backend as be;
use sqlahydrate::*;

pub const ST_RESULT: i32 = 1;
pub const ST_READY: i32 = 2;
pub const ST_OUT: i32 = 4;
pub const ST_FAILED: i32 = 8;
pub const ST_DEFERRED: i32 = 16;

pub fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

pub mod oid {
    pub const BOOL: u32 = 16;
    pub const BYTEA: u32 = 17;
    pub const CHAR: u32 = 18;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT4: u32 = 23;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const JSON: u32 = 114;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const INET: u32 = 869;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const DATE: u32 = 1082;
    pub const TIME: u32 = 1083;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const INTERVAL: u32 = 1186;
    pub const TIMETZ: u32 = 1266;
    pub const NUMERIC: u32 = 1700;
    pub const UUID: u32 = 2950;
    pub const JSONB: u32 = 3802;
    pub const INT4RANGE: u32 = 3904;

    pub const BOOL_ARRAY: u32 = 1000;
    pub const NAME_ARRAY: u32 = 1003;
    pub const INT2_ARRAY: u32 = 1005;
    pub const INT4_ARRAY: u32 = 1007;
    pub const TEXT_ARRAY: u32 = 1009;
    pub const BPCHAR_ARRAY: u32 = 1014;
    pub const VARCHAR_ARRAY: u32 = 1015;
    pub const INT8_ARRAY: u32 = 1016;
    pub const FLOAT4_ARRAY: u32 = 1021;
    pub const FLOAT8_ARRAY: u32 = 1022;
    pub const OID_ARRAY: u32 = 1028;
    pub const TIMESTAMP_ARRAY: u32 = 1115;
    pub const DATE_ARRAY: u32 = 1182;
    pub const TIME_ARRAY: u32 = 1183;
    pub const TIMESTAMPTZ_ARRAY: u32 = 1185;
    pub const NUMERIC_ARRAY: u32 = 1231;
    pub const UUID_ARRAY: u32 = 2951;
    pub const JSON_ARRAY: u32 = 199;
    pub const JSONB_ARRAY: u32 = 3807;
}

// -- binary wire forms ---------------------------------------------------------------------------

pub mod enc {
    pub fn bool(v: bool) -> Vec<u8> {
        vec![u8::from(v)]
    }
    pub fn i2(v: i16) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn i4(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn i8(v: i64) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn u4(v: u32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn f4(v: f32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn f8(v: f64) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }
    pub fn text(v: &str) -> Vec<u8> {
        v.as_bytes().to_vec()
    }
    pub fn jsonb(v: &str) -> Vec<u8> {
        let mut out = vec![1u8];
        out.extend_from_slice(v.as_bytes());
        out
    }

    /// `hex`: 32 hexadecimal digits (hyphens are ignored).
    pub fn uuid(hex: &str) -> Vec<u8> {
        let digits: Vec<u8> = hex.bytes().filter(|b| *b != b'-').collect();
        assert_eq!(digits.len(), 32, "{hex}");
        digits
            .chunks(2)
            .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
            .collect()
    }

    /// Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's algorithm).
    pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
        let y = if m <= 2 { y - 1 } else { y };
        let era = y.div_euclid(400);
        let yoe = y.rem_euclid(400);
        let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146097 + doe - 719468
    }

    /// DATE: days since 2000-01-01.
    pub fn date(y: i64, m: i64, d: i64) -> Vec<u8> {
        i4((days_from_civil(y, m, d) - 10957) as i32)
    }

    pub fn time_micros(h: i64, mi: i64, s: i64, us: i64) -> i64 {
        ((h * 60 + mi) * 60 + s) * 1_000_000 + us
    }

    pub fn time(h: i64, mi: i64, s: i64, us: i64) -> Vec<u8> {
        i8(time_micros(h, mi, s, us))
    }

    /// TIMESTAMP / TIMESTAMPTZ: microseconds since 2000-01-01 00:00:00.
    #[allow(clippy::too_many_arguments)]
    pub fn timestamp(y: i64, m: i64, d: i64, h: i64, mi: i64, s: i64, us: i64) -> Vec<u8> {
        i8((days_from_civil(y, m, d) - 10957) * 86_400_000_000 + time_micros(h, mi, s, us))
    }

    /// A NUMERIC with every header field given (for malformed values too).
    pub fn numeric_raw(ndigits: i16, weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        let mut out = ndigits.to_be_bytes().to_vec();
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for d in digits {
            out.extend_from_slice(&d.to_be_bytes());
        }
        out
    }

    pub fn numeric(neg: bool, weight: i16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        numeric_raw(digits.len() as i16, weight, if neg { 0x4000 } else { 0 }, dscale, digits)
    }

    /// The binary NUMERIC of a plain decimal literal (`-123.4500`): the form the server sends,
    /// with leading and trailing zero groups dropped and the display scale kept.
    pub fn numeric_of(literal: &str) -> Vec<u8> {
        let (neg, rest) = match literal.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, literal),
        };
        let (int_part, frac_part) = rest.split_once('.').unwrap_or((rest, ""));
        let dscale = frac_part.len();
        let int_part = int_part.trim_start_matches('0');
        let int_padded = format!("{}{}", "0".repeat((4 - int_part.len() % 4) % 4), int_part);
        let frac_padded = format!("{}{}", frac_part, "0".repeat((4 - frac_part.len() % 4) % 4));
        let mut groups: Vec<u16> = Vec::new();
        for chunk in int_padded.as_bytes().chunks(4).chain(frac_padded.as_bytes().chunks(4)) {
            if !chunk.is_empty() {
                groups.push(std::str::from_utf8(chunk).unwrap().parse().unwrap());
            }
        }
        let int_groups = int_padded.len() / 4;
        let mut weight = int_groups as i32 - 1;
        while groups.first() == Some(&0) {
            groups.remove(0);
            weight -= 1;
        }
        while groups.last() == Some(&0) {
            groups.pop();
        }
        if groups.is_empty() {
            weight = 0;
        }
        numeric(neg && !groups.is_empty(), weight as i16, dscale as u16, &groups)
    }

    /// A binary array: `dims` the length of each dimension, `elems` the cells in row-major order.
    pub fn array(elem_oid: u32, dims: &[i32], elems: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut out = (dims.len() as i32).to_be_bytes().to_vec();
        let has_null = elems.iter().any(Option::is_none);
        out.extend_from_slice(&i32::from(has_null).to_be_bytes());
        out.extend_from_slice(&elem_oid.to_be_bytes());
        for d in dims {
            out.extend_from_slice(&d.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
        }
        for e in elems {
            match e {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    out.extend_from_slice(b);
                }
            }
        }
        out
    }

    pub fn array1(elem_oid: u32, elems: &[Option<Vec<u8>>]) -> Vec<u8> {
        array(elem_oid, &[elems.len() as i32], elems)
    }
}

/// A DataRow message of cells (`None` is NULL).
pub fn row(cells: &[Option<Vec<u8>>]) -> Vec<u8> {
    let refs: Vec<Option<&[u8]>> = cells.iter().map(|c| c.as_deref()).collect();
    be::data_row(&refs)
}

pub fn some(bytes: Vec<u8>) -> Option<Vec<u8>> {
    Some(bytes)
}

// -- the scripted backend ------------------------------------------------------------------------

/// What the backend answers to one Execute of a scripted statement.
#[derive(Clone)]
pub enum Outcome {
    /// DataRow messages and the CommandComplete tag.
    Rows { rows: Vec<Vec<u8>>, tag: String },
    /// An ErrorResponse after the given DataRow messages; the backend then skips
    /// everything up to the next Sync, as a PostgreSQL does.
    Error { rows: Vec<Vec<u8>>, code: String, message: String },
    /// Bytes sent verbatim in place of the reply to the Execute.
    Raw(Vec<u8>),
}

pub fn rows_of(rows: Vec<Vec<u8>>) -> Outcome {
    let tag = format!("SELECT {}", rows.len());
    Outcome::Rows { rows, tag }
}

pub fn error_of(code: &str, message: &str) -> Outcome {
    Outcome::Error { rows: vec![], code: code.into(), message: message.into() }
}

pub struct StmtScript {
    pub params: Vec<u32>,
    pub columns: Vec<(String, u32)>,
    pub outcomes: VecDeque<Outcome>,
}

pub enum TypeScript {
    Enum { name: String, labels: Vec<String> },
    ArrayOf { name: String, elem: u32 },
    Range { name: String, sub: u32 },
}

#[derive(Default)]
pub struct FakeServer {
    inbuf: Vec<u8>,
    names: HashMap<String, String>,
    scripts: HashMap<String, StmtScript>,
    types: HashMap<u32, TypeScript>,
    parse_errors: HashMap<String, (String, String)>,
    portals: VecDeque<String>,
    skipping: bool,
    /// The server is inside a transaction block (BEGIN seen, no COMMIT / ROLLBACK since).
    in_txn: bool,
    /// Every frontend message tag seen, in order.
    pub seen: Vec<u8>,
    /// Frontend messages as `(tag, body)`, in order.
    pub messages: Vec<(u8, Vec<u8>)>,
    /// The SQL of every Parse, in order.
    pub parsed: Vec<String>,
}

fn cstr(bytes: &[u8]) -> (String, &[u8]) {
    let end = bytes.iter().position(|b| *b == 0).expect("NUL-terminated string");
    (String::from_utf8_lossy(&bytes[..end]).into_owned(), &bytes[end + 1..])
}

impl FakeServer {
    pub fn new() -> FakeServer {
        FakeServer::default()
    }

    /// Script `sql`: its parameter type OIDs, result columns and what each Execute answers
    /// (the last outcome repeats).
    pub fn script(&mut self, sql: &str, params: &[u32], columns: &[(&str, u32)], outcomes: Vec<Outcome>) -> &mut Self {
        self.scripts.insert(
            sql.to_string(),
            StmtScript {
                params: params.to_vec(),
                columns: columns.iter().map(|(n, o)| (n.to_string(), *o)).collect(),
                outcomes: outcomes.into(),
            },
        );
        self
    }

    /// Script `sql` as a query with these columns answering with these rows (cells in the
    /// binary wire form of the columns' types).
    pub fn query(&mut self, sql: &str, columns: &[(&str, u32)], rows: &[Vec<Option<Vec<u8>>>]) -> &mut Self {
        let rows: Vec<Vec<u8>> = rows.iter().map(|r| row(r)).collect();
        self.script(sql, &[], columns, vec![rows_of(rows)])
    }

    /// The backend refuses to Parse `sql` with this error.
    pub fn parse_error(&mut self, sql: &str, code: &str, message: &str) -> &mut Self {
        self.parse_errors.insert(sql.to_string(), (code.into(), message.into()));
        self
    }

    pub fn enum_type(&mut self, oid: u32, name: &str, labels: &[&str]) -> &mut Self {
        self.types.insert(oid, TypeScript::Enum { name: name.into(), labels: labels.iter().map(|l| l.to_string()).collect() });
        self
    }

    pub fn array_type(&mut self, oid: u32, name: &str, elem: u32) -> &mut Self {
        self.types.insert(oid, TypeScript::ArrayOf { name: name.into(), elem });
        self
    }

    pub fn range_type(&mut self, oid: u32, name: &str, sub: u32) -> &mut Self {
        self.types.insert(oid, TypeScript::Range { name: name.into(), sub });
        self
    }

    pub fn tags(&self) -> String {
        self.seen.iter().map(|t| *t as char).collect()
    }

    /// Answer the frontend bytes (messages may be split across calls).
    pub fn respond(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.inbuf.extend_from_slice(bytes);
        let mut out = Vec::new();
        loop {
            if self.inbuf.len() < 5 {
                break;
            }
            let len = u32::from_be_bytes(self.inbuf[1..5].try_into().unwrap()) as usize;
            if self.inbuf.len() < 1 + len {
                break;
            }
            let message: Vec<u8> = self.inbuf.drain(..1 + len).collect();
            self.seen.push(message[0]);
            self.messages.push((message[0], message[5..].to_vec()));
            self.handle(message[0], &message[5..], &mut out);
        }
        out
    }

    fn script_of(&self, sql: &str) -> &StmtScript {
        self.scripts.get(sql).unwrap_or_else(|| panic!("FakeServer: no script for {sql:?}"))
    }

    fn handle(&mut self, tag: u8, body: &[u8], out: &mut Vec<u8>) {
        match tag {
            b'P' => {
                let (name, rest) = cstr(body);
                let (sql, _) = cstr(rest);
                if sql == "BEGIN" {
                    // the flight's unsynced BEGIN: `P B E` with the unnamed statement
                    self.names.insert(name, sql);
                    if !self.skipping {
                        out.extend(be::parse_complete());
                    }
                    return;
                }
                self.parsed.push(sql.clone());
                self.names.insert(name, sql.clone());
                if !self.skipping {
                    if let Some((code, message)) = self.parse_errors.get(&sql) {
                        out.extend(be::error("ERROR", code, message, None, None));
                        self.skipping = true;
                        return;
                    }
                    self.script_of(&sql);
                    out.extend(be::parse_complete());
                }
            }
            b'D' => {
                if self.skipping {
                    return;
                }
                let (name, _) = cstr(&body[1..]);
                let sql = self.names.get(&name).cloned().unwrap_or_else(|| panic!("Describe of unknown statement {name:?}"));
                let script = self.script_of(&sql);
                out.extend(be::param_desc(&script.params));
                if script.columns.is_empty() {
                    out.extend(be::no_data());
                } else {
                    let fields: Vec<(&str, u32)> = script.columns.iter().map(|(n, o)| (n.as_str(), *o)).collect();
                    out.extend(be::row_desc(&fields));
                }
            }
            b'B' => {
                let (_portal, rest) = cstr(body);
                let (statement, _) = cstr(rest);
                let sql = self.names.get(&statement).cloned().unwrap_or_else(|| panic!("Bind of unknown statement {statement:?}"));
                self.portals.push_back(sql);
                if !self.skipping {
                    out.extend(be::bind_complete());
                }
            }
            b'E' => {
                let sql = self.portals.pop_front().expect("Execute without Bind");
                if self.skipping {
                    return;
                }
                if sql == "BEGIN" {
                    self.in_txn = true;
                    out.extend(be::command_complete("BEGIN"));
                    return;
                }
                let script = self.scripts.get_mut(&sql).unwrap_or_else(|| panic!("FakeServer: no script for {sql:?}"));
                let outcome = if script.outcomes.len() > 1 {
                    script.outcomes.pop_front().unwrap()
                } else {
                    script.outcomes.front().cloned().unwrap_or(Outcome::Rows { rows: vec![], tag: "SELECT 0".into() })
                };
                match outcome {
                    Outcome::Rows { rows, tag } => {
                        for r in rows {
                            out.extend(r);
                        }
                        out.extend(be::command_complete(&tag));
                    }
                    Outcome::Error { rows, code, message } => {
                        for r in rows {
                            out.extend(r);
                        }
                        out.extend(be::error("ERROR", &code, &message, None, None));
                        self.skipping = true;
                    }
                    Outcome::Raw(bytes) => out.extend(bytes),
                }
            }
            b'S' => {
                self.skipping = false;
                out.extend(be::ready(if self.in_txn { b'T' } else { b'I' }));
            }
            b'C' => {
                if !self.skipping {
                    out.extend(be::close_complete());
                }
            }
            b'Q' => {
                let (sql, _) = cstr(body);
                self.simple(&sql, out);
            }
            b'X' => {}
            other => panic!("FakeServer: unexpected frontend message {:?}", other as char),
        }
    }

    fn simple(&mut self, sql: &str, out: &mut Vec<u8>) {
        let after = |marker: &str| -> u32 {
            let at = sql.find(marker).unwrap_or_else(|| panic!("FakeServer: {sql}")) + marker.len();
            sql[at..].trim_start().split(|c: char| !c.is_ascii_digit()).next().unwrap().parse().unwrap()
        };
        if sql.contains("pg_catalog.pg_type t") {
            let oid = after("WHERE t.oid OPERATOR(pg_catalog.=)");
            out.extend(be::row_desc(&[
                ("typname", 25),
                ("typtype", 18),
                ("typelem", 26),
                ("rngsubtype", 26),
                ("typbasetype", 26),
                ("nspname", 19),
                ("typrelid", 26),
            ]));
            match self.types.get(&oid).unwrap_or_else(|| panic!("FakeServer: unknown type {oid}")) {
                TypeScript::Enum { name, .. } => out.extend(be::data_row(&[
                    Some(name.as_bytes()),
                    Some(b"e"),
                    Some(b"0"),
                    None,
                    Some(b"0"),
                    Some(b"public"),
                    Some(b"0"),
                ])),
                TypeScript::ArrayOf { name, elem } => {
                    let elem = elem.to_string();
                    out.extend(be::data_row(&[
                        Some(name.as_bytes()),
                        Some(b"b"),
                        Some(elem.as_bytes()),
                        None,
                        Some(b"0"),
                        Some(b"public"),
                        Some(b"0"),
                    ]))
                }
                TypeScript::Range { name, sub } => {
                    let sub = sub.to_string();
                    out.extend(be::data_row(&[
                        Some(name.as_bytes()),
                        Some(b"r"),
                        Some(b"0"),
                        Some(sub.as_bytes()),
                        Some(b"0"),
                        Some(b"public"),
                        Some(b"0"),
                    ]))
                }
            }
            out.extend(be::command_complete("SELECT 1"));
            out.extend(be::ready(b'I'));
        } else if sql.contains("pg_catalog.pg_enum") {
            let oid = after("enumtypid OPERATOR(pg_catalog.=)");
            out.extend(be::row_desc(&[("enumlabel", 19)]));
            let Some(TypeScript::Enum { labels, .. }) = self.types.get(&oid) else {
                panic!("FakeServer: {oid} is not an enum");
            };
            for label in labels {
                out.extend(be::data_row(&[Some(label.as_bytes())]));
            }
            out.extend(be::command_complete(&format!("SELECT {}", labels.len())));
            out.extend(be::ready(b'I'));
        } else if sql.eq_ignore_ascii_case("begin") {
            self.in_txn = true;
            out.extend(be::command_complete("BEGIN"));
            out.extend(be::ready(b'T'));
        } else {
            let verb = sql.split_whitespace().next().unwrap_or("").to_uppercase();
            if matches!(verb.as_str(), "COMMIT" | "ROLLBACK" | "END" | "ABORT") {
                self.in_txn = false;
            }
            out.extend(be::command_complete(&verb));
            out.extend(be::ready(if self.in_txn { b'T' } else { b'I' }));
        }
    }
}

// -- the driver ----------------------------------------------------------------------------------

/// Which entries a `Conn` calls: the separate ones (`ffi_conn_submit*`, `ffi_conn_out`, `ffi_conn_feed`,
/// `ffi_conn_result`) or the combined ones (`*_io`, `ffi_conn_feed_io`, no socket: `fd` is -1).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Plain,
    Io,
}

pub enum Call<'a> {
    Stmt { sql: &'a str, params: Option<&'a str>, begin: bool, many: bool, defer: bool, known: u64 },
    Json { sql: &'a str, params: Option<&'a str>, begin: bool, spec: &'a str },
    Pipeline { payload: &'a str, begin: bool },
    PipelineJson { payload: &'a str, begin: bool, spec: &'a str },
    Independent { payload: &'a str },
}

impl<'a> Call<'a> {
    pub fn stmt(sql: &'a str, params: Option<&'a str>) -> Call<'a> {
        Call::Stmt { sql, params, begin: false, many: false, defer: false, known: 0 }
    }
    pub fn known(sql: &'a str, known: u64) -> Call<'a> {
        Call::Stmt { sql, params: None, begin: false, many: false, defer: false, known }
    }
    pub fn json(sql: &'a str, spec: &'a str) -> Call<'a> {
        Call::Json { sql, params: None, begin: false, spec }
    }
    pub fn pipeline(payload: &'a str) -> Call<'a> {
        Call::Pipeline { payload, begin: false }
    }
    pub fn pipeline_json(payload: &'a str, spec: &'a str) -> Call<'a> {
        Call::PipelineJson { payload, begin: false, spec }
    }
    pub fn independent(payload: &'a str) -> Call<'a> {
        Call::Independent { payload }
    }
}

pub struct Conn {
    pub h: *mut FfiConn,
    pub server: FakeServer,
    pub io: Box<[usize; 8]>,
    /// The buffer `io[4]`/`io[5]` name.
    pub buf: Vec<u8>,
    pub mode: Mode,
    /// 0 = a server reply goes in whole, n = in pieces of n bytes.
    pub chunk: usize,
    /// When the backend has nothing more to say and no result is there: the socket closes.
    pub eof_on_stall: bool,
}

impl Drop for Conn {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.h) };
    }
}

pub fn open_handle() -> *mut FfiConn {
    let dsn = c("postgresql://u:pw@scripted:1/d");
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    assert!(!h.is_null());
    let mut len = 0usize;
    let startup = unsafe { ffi_conn_out(h, &mut len) };
    assert!(!startup.is_null() && len > 0, "the startup packet waits to be written");
    let greeting = be::greeting();
    let status = unsafe { ffi_conn_feed(h, greeting.as_ptr(), greeting.len()) };
    assert_ne!(status & ST_READY, 0, "the greeting makes the session ready");
    h
}

impl Conn {
    pub fn open(server: FakeServer, mode: Mode) -> Conn {
        let h = open_handle();
        let mut buf = vec![0u8; 1 << 16];
        let mut io = Box::new([0usize; 8]);
        io[4] = buf.as_mut_ptr() as usize;
        io[5] = buf.len();
        Conn { h, server, io, buf, mode, chunk: 0, eof_on_stall: false }
    }

    pub fn set_capacity(&mut self, capacity: usize) {
        assert!(capacity <= self.buf.len());
        self.io[5] = capacity;
    }

    fn io_ptr(&mut self) -> *mut usize {
        self.io.as_mut_ptr()
    }

    pub fn dispatch(&mut self, call: &Call) -> i32 {
        let h = self.h;
        let mode = self.mode;
        let io = self.io_ptr();
        let opt = |p: &Option<CString>| p.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        match call {
            Call::Stmt { sql, params, begin, many, defer, known } => {
                let sql = c(sql);
                let params = params.map(c);
                match mode {
                    Mode::Plain => unsafe {
                        ffi_conn_submit(h, sql.as_ptr() as *const u8, opt(&params), *begin as i32, *many as i32, *defer as i32)
                    },
                    Mode::Io => unsafe {
                        *io.add(6) = *known as usize;
                        let flags = *begin as i32 | (*many as i32) << 1 | (*defer as i32) << 2;
                        ffi_conn_submit_io(h, sql.as_ptr() as *const u8, opt(&params), flags, -1, io)
                    },
                }
            }
            Call::Json { sql, params, begin, spec } => {
                let (sql, spec) = (c(sql), c(spec));
                let params = params.map(c);
                match mode {
                    Mode::Plain => unsafe {
                        ffi_conn_submit_json(h, sql.as_ptr() as *const u8, opt(&params), *begin as i32, spec.as_ptr() as *const u8)
                    },
                    Mode::Io => unsafe {
                        ffi_conn_submit_json_io(h, sql.as_ptr() as *const u8, opt(&params), *begin as i32, spec.as_ptr() as *const u8, -1, io)
                    },
                }
            }
            Call::Pipeline { payload, begin } => {
                let payload = c(payload);
                match mode {
                    Mode::Plain => unsafe { ffi_conn_submit_pipeline(h, payload.as_ptr() as *const u8, *begin as i32) },
                    Mode::Io => unsafe { ffi_conn_submit_pipeline_io(h, payload.as_ptr() as *const u8, *begin as i32, -1, io) },
                }
            }
            Call::PipelineJson { payload, begin, spec } => {
                let (payload, spec) = (c(payload), c(spec));
                match mode {
                    Mode::Plain => unsafe {
                        ffi_conn_submit_pipeline_json(h, payload.as_ptr() as *const u8, *begin as i32, spec.as_ptr() as *const u8)
                    },
                    Mode::Io => unsafe {
                        ffi_conn_submit_pipeline_json_io(h, payload.as_ptr() as *const u8, *begin as i32, spec.as_ptr() as *const u8, -1, io)
                    },
                }
            }
            Call::Independent { payload } => {
                let payload = c(payload);
                match mode {
                    Mode::Plain => unsafe { ffi_conn_submit_independent(h, payload.as_ptr() as *const u8) },
                    Mode::Io => unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, -1, io) },
                }
            }
        }
    }

    /// The request bytes a call or feed left for the caller to write.
    pub fn grab_out(&mut self, status: i32) -> Vec<u8> {
        if status & ST_OUT == 0 {
            return Vec::new();
        }
        match self.mode {
            Mode::Plain => {
                let mut len = 0usize;
                let ptr = unsafe { ffi_conn_out(self.h, &mut len) };
                if ptr.is_null() {
                    return Vec::new();
                }
                unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
            }
            Mode::Io => {
                assert_ne!(self.io[1], 0, "ST_OUT is set exactly when io[1] is not zero");
                unsafe { std::slice::from_raw_parts(self.io[0] as *const u8, self.io[1]) }.to_vec()
            }
        }
    }

    /// The finished statement's result (taking a deferred one's render too).
    pub fn grab_result(&mut self, status: i32) -> Option<Vec<u8>> {
        if status & ST_RESULT == 0 {
            return None;
        }
        let bytes = match self.mode {
            Mode::Plain => {
                let mut len = 0usize;
                let ptr = unsafe { ffi_conn_result(self.h, &mut len) };
                assert!(!ptr.is_null(), "the result bit is set but there is no result");
                unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
            }
            Mode::Io => {
                let (len, ptr) = (self.io[2], self.io[3]);
                if status & ST_DEFERRED != 0 {
                    assert_ne!(ptr, 0, "a deferred marker is never copied");
                }
                if ptr == 0 {
                    assert!(len <= self.io[5], "copied but longer than the capacity");
                    self.buf[..len].to_vec()
                } else {
                    unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }.to_vec()
                }
            }
        };
        if bytes == b"{\"deferred\":true}" {
            let mut len = 0usize;
            let ptr = unsafe { ffi_conn_finish(self.h, &mut len) };
            return Some(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec());
        }
        Some(bytes)
    }

    pub fn feed(&mut self, data: &[u8]) -> i32 {
        match self.mode {
            Mode::Plain => unsafe { ffi_conn_feed(self.h, data.as_ptr(), data.len()) },
            Mode::Io => {
                let io = self.io_ptr();
                unsafe { ffi_conn_feed_io(self.h, data.as_ptr(), data.len() as i32, -1, io) }
            }
        }
    }

    pub fn eof(&mut self) -> i32 {
        unsafe { ffi_conn_eof(self.h) }
    }

    /// Serve the conversation a submitted call started until its result arrives.
    pub fn settle(&mut self, mut status: i32) -> Vec<u8> {
        let mut out = self.grab_out(status);
        let mut result = self.grab_result(status);
        let mut rounds = 0;
        while result.is_none() {
            rounds += 1;
            assert!(rounds < 50, "the conversation does not end");
            assert_eq!(status & ST_FAILED, 0, "the connection failed with no result");
            let reply = self.server.respond(&out);
            out.clear();
            if reply.is_empty() && self.eof_on_stall {
                let mut status = self.eof();
                if self.mode == Mode::Io {
                    status = self.feed(&[]);
                }
                return self.grab_result(status).expect("an envelope after EOF");
            }
            assert!(!reply.is_empty(), "the engine waits and the server has nothing to say (sent so far: {})", self.server.tags());
            let pieces: Vec<&[u8]> = if self.chunk == 0 { vec![&reply[..]] } else { reply.chunks(self.chunk).collect() };
            for piece in pieces {
                status = self.feed(piece);
                out.extend(self.grab_out(status));
                if result.is_none() {
                    result = self.grab_result(status);
                }
            }
        }
        result.unwrap()
    }

    pub fn run(&mut self, call: &Call) -> Vec<u8> {
        let status = self.dispatch(call);
        self.settle(status)
    }

    pub fn run_str(&mut self, call: &Call) -> String {
        String::from_utf8(self.run(call)).expect("the result is UTF-8")
    }

    pub fn failure(&self) -> Option<String> {
        let p = unsafe { ffi_conn_failure(self.h) };
        if p.is_null() {
            return None;
        }
        let s = unsafe { std::ffi::CStr::from_ptr(p as *const std::os::raw::c_char) }.to_string_lossy().into_owned();
        unsafe { ffi_free_string(p) };
        let body: serde_json::Value = serde_json::from_str(&s).expect("the failure is a JSON error envelope");
        Some(body["error"]["message"].as_str().expect("a message").to_string())
    }
}

// -- crash probes --------------------------------------------------------------------------------

/// Run `body` in a child process (this test binary, re-run on the one test `name`): a call that
/// aborts or segfaults the process fails the probe instead of killing the whole test run.
pub fn probe(name: &str, body: impl FnOnce()) {
    use std::os::unix::process::ExitStatusExt as _;
    if std::env::var_os("PGF_PROBE_CHILD").is_some() {
        body();
        return;
    }
    let exe = std::env::current_exe().expect("the test binary's path");
    let output = std::process::Command::new(exe)
        .args([name, "--exact", "--test-threads=1", "--nocapture"])
        .env("PGF_PROBE_CHILD", "1")
        .output()
        .expect("the probe process starts");
    assert!(
        output.status.success(),
        "{name}: the probe process ended with {:?} (signal {:?})\nstderr: {}",
        output.status.code(),
        output.status.signal(),
        String::from_utf8_lossy(&output.stderr).lines().take(12).collect::<Vec<_>>().join("\n")
    );
}
