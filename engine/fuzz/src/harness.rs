//! Fuzz harnesses shared by the cargo-fuzz targets, the seed generator
//! (`src/bin/gen_seeds.rs`) and the replay test (`tests/fuzz_replay.rs`). Only
//! the crate's public API is used.
//!
//! Input layout (both targets): byte 0 selects the scenario, byte 1 the chunking
//! of the server bytes (0 = one piece, n = pieces of pseudo-random 1..=n bytes),
//! the rest is what the "server" sends.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use sqlahydrate::sio::{Client, ConnConfig, Core, IsNull, ToSql, Type};

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

/// A trust-auth greeting: AuthenticationOk, a parameter, key data, ReadyForQuery.
pub fn greeting() -> Vec<u8> {
    let mut out = msg(b'R', &0i32.to_be_bytes());
    out.extend(msg(b'S', b"client_encoding\0UTF8\0"));
    out.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    out.extend(msg(b'Z', b"I"));
    out
}

fn prepare_reply() -> Vec<u8> {
    let mut out = msg(b'1', &[]);
    let mut pd = 1i16.to_be_bytes().to_vec();
    pd.extend_from_slice(&25u32.to_be_bytes());
    out.extend(msg(b't', &pd));
    let mut rd = 2i16.to_be_bytes().to_vec();
    for (name, oid) in [(&b"a"[..], 25u32), (b"b", 23)] {
        rd.extend_from_slice(name);
        rd.push(0);
        rd.extend_from_slice(&[0; 6]);
        rd.extend_from_slice(&oid.to_be_bytes());
        rd.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0]);
    }
    out.extend(msg(b'T', &rd));
    out.extend(msg(b'Z', b"I"));
    out
}

pub struct Chunker {
    max: usize,
    state: u32,
}

impl Chunker {
    pub fn new(byte: u8) -> Chunker {
        Chunker { max: byte as usize, state: 0x9E37_79B9 ^ u32::from(byte) }
    }

    pub fn split<'a>(&mut self, mut data: &'a [u8]) -> Vec<&'a [u8]> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let n = if self.max == 0 {
                data.len()
            } else {
                self.state = self.state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                1 + (self.state >> 16) as usize % self.max
            }
            .min(data.len());
            let (a, b) = data.split_at(n);
            out.push(a);
            data = b;
        }
        out
    }
}

/// A parameter written as one byte for any declared type.
#[derive(Debug)]
struct Anything;

impl ToSql for Anything {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&[1]);
        Ok(IsNull::No)
    }
    fn accepts(_: &Type) -> bool {
        true
    }
    postgres_types::to_sql_checked!();
}

fn config(password: Option<&str>) -> ConnConfig {
    let mut c = tokio_postgres::config::Config::new();
    c.host("fuzz").port(1).user("u").dbname("d");
    if let Some(p) = password {
        c.password(p);
    }
    ConnConfig::from_config(&c).expect("config")
}

fn poll(fut: &mut Pin<Box<dyn Future<Output = ()>>>) -> bool {
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    fut.as_mut().poll(&mut cx).is_ready()
}

pub const CORE_MODES: u8 = 8;

/// Feed `data` into a `Core` in the scenario `data[0]` names; a panic, a hang,
/// or a request still pending after EOF is a finding.
pub fn run_core(data: &[u8]) {
    use futures_util::StreamExt as _;
    if data.len() < 2 {
        return;
    }
    let mode = data[0] % CORE_MODES;
    let mut chunker = Chunker::new(data[1]);
    let body = &data[2..];

    if mode < 2 {
        let mut core = Core::new(&config(if mode == 0 { Some("pw") } else { None }));
        let _ = core.take_out();
        for piece in chunker.split(body) {
            core.feed(piece);
            let _ = core.take_out();
            assert!(!(core.is_ready() && core.failure().is_some()));
        }
        core.on_eof();
        assert!(core.failure().is_some());
        assert!(!core.is_ready());
        return;
    }

    let mut core = Core::new(&config(None));
    let _ = core.take_out();
    core.feed(&greeting());
    assert!(core.is_ready());
    let client = Client::new(core);
    let c = client.clone();

    let mut fut: Pin<Box<dyn Future<Output = ()>>> = match mode {
        2 => Box::pin(async move {
            let _ = c.batch_execute("select 1").await;
        }),
        3 => Box::pin(async move {
            let _ = c.prepare("select $1").await;
        }),
        4 | 7 => {
            // A statement prepared against a valid reply, then executed against the fuzz bytes.
            let mut setup: Pin<Box<dyn Future<Output = Option<sqlahydrate::sio::Statement>>>> = {
                let c = client.clone();
                Box::pin(async move { c.prepare("select $1").await.ok() })
            };
            let waker = futures_util::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(setup.as_mut().poll(&mut cx).is_pending());
            let _ = client.core().borrow_mut().take_out();
            client.core().borrow_mut().feed(&prepare_reply());
            let Poll::Ready(Some(statement)) = setup.as_mut().poll(&mut cx) else {
                panic!("setup prepare must succeed");
            };
            let both = mode == 7;
            Box::pin(async move {
                let one = Anything;
                let params: [&(dyn ToSql + Sync); 1] = [&one];
                if let Ok(stream) = c.query_raw(&statement, params).await {
                    let mut stream = Box::pin(stream);
                    while let Some(row) = stream.next().await {
                        if let Ok(row) = row {
                            for i in 0..row.columns().len() {
                                let _ = row.get_raw(i);
                            }
                        }
                    }
                    let _ = stream.rows_affected();
                }
                if both {
                    let _ = c.prepare("select $1").await;
                }
            })
        }
        5 => {
            let (a, b, d) = (client.clone(), client.clone(), client.clone());
            Box::pin(async move {
                let _ = futures_util::future::join3(
                    a.prepare("select $1"),
                    b.batch_execute("select 1"),
                    d.prepare_typed("select $1", &[Type::TEXT]),
                )
                .await;
            })
        }
        _ => {
            // Two statements prepared and dropped: their Close batch precedes the next requests.
            let waker = futures_util::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            for i in 0..2 {
                let c2 = client.clone();
                let mut setup: Pin<Box<dyn Future<Output = Option<sqlahydrate::sio::Statement>>>> =
                    Box::pin(async move { c2.prepare("select $1").await.ok() });
                assert!(setup.as_mut().poll(&mut cx).is_pending());
                let _ = client.core().borrow_mut().take_out();
                if i > 0 {
                    // The first statement's Close rode in front of this request.
                    let mut closed = msg(b'3', &[]);
                    closed.extend(msg(b'Z', b"I"));
                    client.core().borrow_mut().feed(&closed);
                }
                client.core().borrow_mut().feed(&prepare_reply());
                let Poll::Ready(Some(statement)) = setup.as_mut().poll(&mut cx) else {
                    panic!("setup prepare must succeed");
                };
                drop(statement);
            }
            let (a, b) = (client.clone(), client.clone());
            Box::pin(async move {
                let _ = futures_util::future::join(a.prepare("select 1"), b.batch_execute("select 2")).await;
            })
        }
    };

    let mut done = poll(&mut fut);
    for piece in chunker.split(body) {
        client.core().borrow_mut().feed(piece);
        let _ = client.core().borrow_mut().take_out();
        if !done {
            done = poll(&mut fut);
        }
    }
    if !done {
        client.core().borrow_mut().on_eof();
        assert!(poll(&mut fut), "a request is still pending after EOF");
    }
}

// -- the C interface ---------------------------------------------------------------------------------

pub struct FfiCase {
    pub sql: &'static str,
    pub params: Option<&'static str>,
    pub many: bool,
}

pub const FFI_CASES: [FfiCase; 8] = [
    FfiCase { sql: "select $1::int4 as a, $2::text as b", params: Some(r#"[1, "x"]"#), many: false },
    FfiCase { sql: "select g, md5(g::text) from generate_series(1, 10) g", params: None, many: false },
    FfiCase { sql: "insert into t (a, b) values ($1, $2)", params: Some(r#"[[1,2,3],["x","y",null]]"#), many: true },
    FfiCase {
        sql: "insert into t (a, b) values ($1, $2)",
        params: Some(
            r#"[[1,2,3,4,5,6,7,8,9,10,11,12],["a","b","c","d","e","f","g","h","i","j","k","l"]]"#,
        ),
        many: true,
    },
    FfiCase { sql: "select $1::mood", params: Some(r#"["happy"]"#), many: false },
    FfiCase { sql: "select $1 as x", params: Some("[null]"), many: false },
    FfiCase { sql: "create table x (a int)", params: None, many: false },
    FfiCase { sql: "commit", params: None, many: false },
];

fn assert_envelope(bytes: &[u8]) {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .unwrap_or_else(|e| panic!("envelope is not JSON ({e}): {:?}", String::from_utf8_lossy(bytes)));
    assert!(value.is_object(), "envelope is not an object");
}

/// Drive a statement through `ffi_conn_open/feed/out/submit/result/finish/eof`
/// with the fuzz bytes as the server's replies.
///
/// byte 0: bits 0-2 statement, bit 3 feed the bytes to the handshake instead,
/// bit 4 begin, bit 5 defer; byte 1: chunking.
pub fn run_ffi(data: &[u8]) {
    use sqlahydrate::*;
    use std::ffi::CString;
    if data.len() < 2 {
        return;
    }
    let case = &FFI_CASES[(data[0] & 7) as usize];
    let handshake = data[0] & 8 != 0;
    let begin = data[0] & 16 != 0;
    let defer = data[0] & 32 != 0;
    let mut chunker = Chunker::new(data[1]);
    let body = &data[2..];

    let dsn = CString::new("postgresql://u:pw@fuzz:1/d").unwrap();
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    assert!(!h.is_null());
    let mut len = 0usize;
    let drain = |h: *mut FfiConn, len: &mut usize| {
        let p = unsafe { ffi_conn_out(h, len) };
        if !p.is_null() {
            let s = unsafe { std::slice::from_raw_parts(p, *len) };
            assert!(!s.is_empty());
        }
    };
    drain(h, &mut len);

    if handshake {
        for piece in chunker.split(body) {
            let status = unsafe { ffi_conn_feed(h, piece.as_ptr(), piece.len()) };
            drain(h, &mut len);
            assert!(!(status & 2 != 0 && status & 8 != 0), "ready and failed at once");
        }
        let status = unsafe { ffi_conn_eof(h) };
        assert!(status & 8 != 0);
        unsafe { ffi_conn_free(h) };
        return;
    }

    let g = greeting();
    let status = unsafe { ffi_conn_feed(h, g.as_ptr(), g.len()) };
    assert!(status & 2 != 0, "greeting must make the session ready");
    drain(h, &mut len);

    let sql = CString::new(case.sql).unwrap();
    let params = case.params.map(|p| CString::new(p).unwrap());
    let params_ptr = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
    let mut status = unsafe {
        ffi_conn_submit(h, sql.as_ptr() as *const u8, params_ptr, begin as i32, case.many as i32, defer as i32)
    };
    drain(h, &mut len);

    let mut result: Option<Vec<u8>> = None;
    let take = |h: *mut FfiConn, status: i32, result: &mut Option<Vec<u8>>| {
        if status & 1 != 0 && result.is_none() {
            let mut l = 0usize;
            let p = unsafe { ffi_conn_result(h, &mut l) };
            assert!(!p.is_null());
            let bytes = unsafe { std::slice::from_raw_parts(p, l) }.to_vec();
            assert_envelope(&bytes);
            if bytes == br#"{"deferred":true}"# {
                let mut l = 0usize;
                let p = unsafe { ffi_conn_finish(h, &mut l) };
                let full = unsafe { std::slice::from_raw_parts(p, l) }.to_vec();
                assert_envelope(&full);
                *result = Some(full);
            } else {
                *result = Some(bytes);
            }
        }
    };
    take(h, status, &mut result);
    for piece in chunker.split(body) {
        status = unsafe { ffi_conn_feed(h, piece.as_ptr(), piece.len()) };
        drain(h, &mut len);
        take(h, status, &mut result);
    }
    if result.is_none() {
        status = unsafe { ffi_conn_eof(h) };
        take(h, status, &mut result);
        assert!(result.is_some(), "no envelope after EOF (status {status})");
        assert!(status & 8 != 0);
    }
    let failure = unsafe { ffi_conn_failure(h) };
    if !failure.is_null() {
        unsafe { ffi_free_string(failure) };
    }
    unsafe { ffi_conn_terminate(h) };
    unsafe { ffi_conn_free(h) };
}

// -- pipelines ---------------------------------------------------------------------------------------

/// A pipeline of 1-4 statements (and, by bit 2, a pending Close batch in front of
/// it), fed the fuzz bytes as the server's replies; bit 3 abandons the pipeline
/// (drops it unread) instead of draining it; bit 7 runs the same through the C
/// interface (`ffi_conn_submit_pipeline`) and requires a JSON envelope. A panic,
/// a hang, or a request still pending after EOF is a finding.
///
/// byte 0: bits 0-1 statements - 1, bit 2 closers, bit 3 abandon, bit 7 C interface;
/// byte 1: chunking.
pub fn run_pipeline(data: &[u8]) {
    use futures_util::StreamExt as _;
    if data.len() < 2 {
        return;
    }
    let count = 1 + (data[0] & 3) as usize;
    let closers = data[0] & 4 != 0;
    let abandon = data[0] & 8 != 0;
    let mut chunker = Chunker::new(data[1]);
    let body = &data[2..];

    if data[0] & 0x80 != 0 {
        run_ffi_pipeline(count, chunker, body);
        return;
    }

    let mut core = Core::new(&config(None));
    let _ = core.take_out();
    core.feed(&greeting());
    assert!(core.is_ready());
    let client = Client::new(core);
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut prepare_one = |client: &Client, with_close_batch: bool| {
        let c = client.clone();
        let mut setup: Pin<Box<dyn Future<Output = Option<sqlahydrate::sio::Statement>>>> =
            Box::pin(async move { c.prepare("select $1").await.ok() });
        assert!(setup.as_mut().poll(&mut cx).is_pending());
        let _ = client.core().borrow_mut().take_out();
        if with_close_batch {
            let mut closed = msg(b'3', &[]);
            closed.extend(msg(b'Z', b"I"));
            client.core().borrow_mut().feed(&closed);
        }
        client.core().borrow_mut().feed(&prepare_reply());
        let Poll::Ready(Some(statement)) = setup.as_mut().poll(&mut cx) else {
            panic!("setup prepare must succeed");
        };
        statement
    };
    let statement = prepare_one(&client, false);
    if closers {
        drop(prepare_one(&client, false));
    }
    let one = Anything;
    let params: [&(dyn ToSql + Sync); 1] = [&one];
    let items: Vec<(&sqlahydrate::sio::Statement, &[&(dyn ToSql + Sync)])> =
        (0..count).map(|_| (&statement, &params[..])).collect();
    let Ok(mut pipeline) = client.query_pipeline(&items) else {
        panic!("a ready core must accept a pipeline");
    };
    let _ = client.core().borrow_mut().take_out();
    if abandon {
        drop(pipeline);
        for piece in chunker.split(body) {
            client.core().borrow_mut().feed(piece);
            let _ = client.core().borrow_mut().take_out();
        }
        client.core().borrow_mut().on_eof();
        return;
    }
    let mut fut: Pin<Box<dyn Future<Output = ()>>> = Box::pin(async move {
        for stream in pipeline.statements() {
            while let Some(row) = stream.next().await {
                if let Ok(row) = row {
                    for i in 0..row.columns().len() {
                        let _ = row.get_raw(i);
                    }
                }
            }
            let _ = stream.rows_affected();
        }
        let _ = pipeline.finished().await;
    });
    let mut done = poll(&mut fut);
    for piece in chunker.split(body) {
        client.core().borrow_mut().feed(piece);
        let _ = client.core().borrow_mut().take_out();
        if !done {
            done = poll(&mut fut);
        }
    }
    if !done {
        client.core().borrow_mut().on_eof();
        assert!(poll(&mut fut), "a pipeline is still pending after EOF");
    }
}

fn run_ffi_pipeline(count: usize, mut chunker: Chunker, body: &[u8]) {
    use sqlahydrate::*;
    use std::ffi::CString;
    let dsn = CString::new("postgresql://u:pw@fuzz:1/d").unwrap();
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    assert!(!h.is_null());
    let mut len = 0usize;
    let g = greeting();
    let status = unsafe { ffi_conn_feed(h, g.as_ptr(), g.len()) };
    assert!(status & 2 != 0, "greeting must make the session ready");
    unsafe { ffi_conn_out(h, &mut len) };
    let statements: Vec<serde_json::Value> = (0..count)
        .map(|i| serde_json::json!(["select $1::text, $2::int4", [format!("p{i}"), i]]))
        .collect();
    let payload = CString::new(serde_json::Value::Array(statements).to_string()).unwrap();
    let mut status = unsafe { ffi_conn_submit_pipeline(h, payload.as_ptr() as *const u8, 0) };
    unsafe { ffi_conn_out(h, &mut len) };
    let mut result: Option<Vec<u8>> = None;
    let take = |h: *mut FfiConn, status: i32, result: &mut Option<Vec<u8>>| {
        if status & 1 != 0 && result.is_none() {
            let mut l = 0usize;
            let p = unsafe { ffi_conn_result(h, &mut l) };
            assert!(!p.is_null());
            let bytes = unsafe { std::slice::from_raw_parts(p, l) }.to_vec();
            assert_envelope(&bytes);
            *result = Some(bytes);
        }
    };
    take(h, status, &mut result);
    for piece in chunker.split(body) {
        status = unsafe { ffi_conn_feed(h, piece.as_ptr(), piece.len()) };
        unsafe { ffi_conn_out(h, &mut len) };
        take(h, status, &mut result);
    }
    if result.is_none() {
        status = unsafe { ffi_conn_eof(h) };
        take(h, status, &mut result);
        assert!(result.is_some(), "no envelope after EOF (status {status})");
        assert!(status & 8 != 0);
    }
    unsafe { ffi_conn_terminate(h) };
    unsafe { ffi_conn_free(h) };
}

// -- find_json: rows rendered straight from the wire ----------------------------------------------------

/// Pulls the fuzz input a byte at a time; past its end every byte is 0, so an input always means
/// the same thing.
struct Taker<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Taker<'a> {
    fn byte(&mut self) -> u8 {
        let b = self.data.get(self.at).copied().unwrap_or(0);
        self.at += 1;
        b
    }

    fn more(&self) -> bool {
        self.at < self.data.len()
    }

    fn below(&mut self, n: usize) -> usize {
        usize::from(self.byte()) % n.max(1)
    }

    fn take(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.byte()).collect()
    }

    fn u32(&mut self) -> u32 {
        u32::from_be_bytes([self.byte(), self.byte(), self.byte(), self.byte()])
    }
}

const OID_BOOL: u32 = 16;
const OID_INT2: u32 = 21;
const OID_INT4: u32 = 23;
const OID_INT8: u32 = 20;
const OID_TEXT: u32 = 25;
const OID_UUID: u32 = 2950;
const OID_DATE: u32 = 1082;
const OID_JSON: u32 = 114;
const OID_JSONB: u32 = 3802;

/// Types a relationship may be keyed on.
const KEY_TYPES: [u32; 7] = [OID_INT2, OID_INT4, OID_INT8, OID_TEXT, OID_UUID, OID_BOOL, OID_DATE];

/// The column types a statement's rendered columns are drawn from: ints and text; every scalar;
/// arrays; the temporal and numeric ones; types the renderer does not cover; json, uuid, text.
const TYPE_SETS: [&[u32]; 6] = [
    &[21, 23, 20, 25, 1043],
    &[16, 21, 23, 20, 26, 700, 701, 1700, 25, 1043, 1042, 19, 2950, 1082, 1083, 1114, 1184, 114, 3802],
    &[1007, 1009, 1016, 1000, 1022, 1231, 2951, 1182, 1185, 3807, 199, 1005],
    &[1700, 1082, 1083, 1114, 1184, 701],
    &[1186, 17, 1266, 869, 3904, 18, 701, 23, 25],
    &[114, 3802, 2950, 25],
];

const JSON_TEXTS: [&str; 8] = ["1", "-0.5", "\"s\"", "null", "true", "[]", "{\"k\": [1, 2, {\"a\": null}]}", "\"\\u00e9\\n\""];

fn array_element(oid: u32) -> Option<u32> {
    Some(match oid {
        1000 => 16,
        1005 => 21,
        1007 => 23,
        1016 => 20,
        1009 => 25,
        1022 => 701,
        1231 => 1700,
        2951 => 2950,
        1182 => 1082,
        1185 => 1184,
        3807 => OID_JSONB,
        199 => OID_JSON,
        _ => return None,
    })
}

fn is_json(oid: u32) -> bool {
    matches!(oid, OID_JSON | OID_JSONB | 199 | 3807)
}

fn data_row(cells: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut body = (cells.len() as i16).to_be_bytes().to_vec();
    for cell in cells {
        match cell {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }
    msg(b'D', &body)
}

fn array_cell(t: &mut Taker, elem: u32) -> Vec<u8> {
    let ndim = [1usize, 1, 1, 1, 2, 2, 3, 0][t.below(8)] + if t.byte() % 32 == 0 { 6 } else { 0 };
    let dims: Vec<i32> = (0..ndim).map(|_| t.below(4) as i32).collect();
    let mut out = (ndim as i32).to_be_bytes().to_vec();
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&elem.to_be_bytes());
    for d in &dims {
        out.extend_from_slice(&d.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
    }
    let total: i32 = dims.iter().product();
    for _ in 0..total.min(40) {
        if t.below(6) == 0 {
            out.extend_from_slice(&(-1i32).to_be_bytes());
        } else {
            let cell = typed_cell(t, elem);
            out.extend_from_slice(&(cell.len() as i32).to_be_bytes());
            out.extend_from_slice(&cell);
        }
    }
    out
}

/// Text made of what the bytes pick: printable ASCII, quotes, backslashes, newlines, a multi-byte letter.
fn text_cell(t: &mut Taker) -> Vec<u8> {
    let n = t.below(20);
    let mut out = String::new();
    for _ in 0..n {
        let b = t.byte();
        out.push(match b % 24 {
            0 => '"',
            1 => '\\',
            2 => '\n',
            3 => 'é',
            4 => '😀',
            _ => char::from(32 + b % 90),
        });
    }
    out.into_bytes()
}

/// The binary form of a value of the type (a few of the values are ones the renderer refuses).
fn typed_cell(t: &mut Taker, oid: u32) -> Vec<u8> {
    if let Some(elem) = array_element(oid) {
        return array_cell(t, elem);
    }
    match oid {
        OID_BOOL => vec![t.byte() % 2],
        OID_INT2 => t.take(2),
        OID_INT4 | 26 | 700 => t.take(4),
        OID_INT8 | 701 => t.take(8),
        OID_UUID => t.take(16),
        OID_DATE => (((t.byte() as i8) as i32) * 10_000 + (t.u32() % 10_000) as i32).to_be_bytes().to_vec(),
        1083 => (i64::from(t.byte() % 200) * 400_000_000 + i64::from(t.u32())).to_be_bytes().to_vec(),
        1114 | 1184 => (i64::from(t.byte() % 100) * 1_000_000_000_000_000 + i64::from(t.u32()) * 1000).to_be_bytes().to_vec(),
        1700 => {
            let ndigits = t.below(6) as i16;
            let sign = [0u16, 0, 0, 0, 0, 0x4000, 0x4000, 0xC000, 0xD000, 0xF000, 0, 0, 0, 0, 0, 0x1234][t.below(16)];
            let weight = [0i16, 0, 1, 2, -1, -3, 5, 0, 0, 1, 2, -2, 3, 4, i16::MIN, i16::MAX][t.below(16)];
            let dscale = [0u16, 1, 2, 4, 7, 2, 3, 6, 0, 1, 20, 100, 8, 5, 16383, u16::MAX][t.below(16)];
            let mut out = if t.below(24) == 0 { ndigits + 1 } else { ndigits }.to_be_bytes().to_vec();
            out.extend_from_slice(&weight.to_be_bytes());
            out.extend_from_slice(&sign.to_be_bytes());
            out.extend_from_slice(&dscale.to_be_bytes());
            for _ in 0..ndigits {
                let digit = (u16::from(t.byte()) << 8 | u16::from(t.byte())) % if t.below(40) == 0 { u16::MAX } else { 10_000 };
                out.extend_from_slice(&digit.to_be_bytes());
            }
            out
        }
        OID_TEXT | 1043 | 1042 | 19 => text_cell(t),
        OID_JSON => JSON_TEXTS[t.below(JSON_TEXTS.len())].as_bytes().to_vec(),
        OID_JSONB => {
            let mut out = vec![1u8];
            out.extend_from_slice(JSON_TEXTS[t.below(JSON_TEXTS.len())].as_bytes());
            out
        }
        _ => {
            let n = t.below(24);
            t.take(n)
        }
    }
}

/// A cell of a row that is well-formed as a whole: NULL or a well-typed value.
fn clean_cell(t: &mut Taker, oid: u32) -> Option<Vec<u8>> {
    if t.byte() % 12 == 0 {
        None
    } else {
        Some(typed_cell(t, oid))
    }
}

/// A cell that may be wrong: random bytes, one bit flipped, cut short.
fn bad_cell(t: &mut Taker, oid: u32) -> Option<Vec<u8>> {
    if is_json(oid) {
        // PostgreSQL validates json on input: the cell is a well-formed text or NULL
        return clean_cell(t, oid);
    }
    match t.byte() % 4 {
        0 => {
            let n = t.below(30);
            Some(t.take(n))
        }
        1 => {
            let mut cell = typed_cell(t, oid);
            if !cell.is_empty() {
                let at = t.below(cell.len());
                cell[at] ^= 1 << t.below(8);
            }
            Some(cell)
        }
        2 => {
            let mut cell = typed_cell(t, oid);
            let keep = t.below(cell.len() + 1);
            cell.truncate(keep);
            Some(cell)
        }
        _ => None,
    }
}

/// The rows a statement answers with, framed by hand: mostly well-formed ones, now and then one with
/// a wrong cell, the wrong cell count, a claimed length that is not there, a message cut short, or raw bytes.
fn rows_for(t: &mut Taker, columns: &[u32], budget: &mut usize) -> Vec<u8> {
    let mut out = Vec::new();
    let has_json = columns.iter().any(|c| is_json(*c));
    for _ in 0..t.below(7) {
        if !t.more() || *budget == 0 {
            break;
        }
        *budget -= 1;
        match t.byte() % 40 {
            0..=33 => {
                let cells: Vec<Option<Vec<u8>>> = columns.iter().map(|c| clean_cell(t, *c)).collect();
                out.extend(data_row(&cells));
            }
            34 => {
                let cells: Vec<Option<Vec<u8>>> = columns.iter().map(|c| bad_cell(t, *c)).collect();
                out.extend(data_row(&cells));
            }
            35 => {
                let n = t.below(columns.len() + 4);
                let cells: Vec<Option<Vec<u8>>> = (0..n).map(|i| clean_cell(t, columns.get(i).copied().unwrap_or(OID_INT4))).collect();
                out.extend(data_row(&cells));
            }
            36 if !has_json => {
                // a cell whose length field claims more than the message has (or is not a length)
                let cells: Vec<Option<Vec<u8>>> = columns.iter().map(|c| clean_cell(t, *c)).collect();
                let mut row = data_row(&cells);
                if row.len() > 7 {
                    let claim = [100i32, i32::MAX, -7, i32::MIN, 1 << 30][t.below(5)].to_be_bytes();
                    let at = 7 + t.below(row.len() - 7);
                    for (i, b) in claim.iter().enumerate() {
                        if let Some(slot) = row.get_mut(at + i) {
                            *slot = *b;
                        }
                    }
                }
                out.extend(row);
            }
            37 if !has_json => {
                // the message's own length claims more than arrives, then whatever follows
                let cells: Vec<Option<Vec<u8>>> = columns.iter().map(|c| clean_cell(t, *c)).collect();
                let mut row = data_row(&cells);
                let extra = 1 + t.below(200) as u32;
                let len = u32::from_be_bytes([row[1], row[2], row[3], row[4]]) + extra;
                row[1..5].copy_from_slice(&len.to_be_bytes());
                out.extend(row);
            }
            38 if !has_json => {
                let n = t.below(40);
                out.extend(t.take(n));
            }
            _ => {
                let cells: Vec<Option<Vec<u8>>> = columns.iter().map(|c| clean_cell(t, *c)).collect();
                out.extend(data_row(&cells));
            }
        }
    }
    out
}

struct JsonLayout {
    columns: Vec<Vec<u32>>,
    spec: String,
}

fn rendered_columns(t: &mut Taker, set: &[u32]) -> Vec<u32> {
    (0..1 + t.below(3)).map(|_| set[t.below(set.len())]).collect()
}

fn names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("c{i}")).collect()
}

/// The statements' columns (rendered ones first, then key columns) and the spec over them.
fn json_layout(shape: u8, kind: u8, set: &[u32], t: &mut Taker) -> JsonLayout {
    use serde_json::json;
    let key = |t: &mut Taker| KEY_TYPES[t.below(KEY_TYPES.len())];
    // the child's key type is the parent's, or sometimes another width of the same class
    let sibling = |t: &mut Taker, k: u32| -> u32 {
        match (k, t.below(4)) {
            (OID_INT2 | OID_INT4 | OID_INT8, 0) => [OID_INT2, OID_INT4, OID_INT8][t.below(3)],
            _ => k,
        }
    };
    match shape % 6 {
        0 => {
            let r = rendered_columns(t, set);
            let spec = json!({"nodes": [{"keys": names(r.len()), "own": [], "kind": 0, "rels": []}]});
            JsonLayout { columns: vec![r], spec: spec.to_string() }
        }
        1 | 2 => {
            let (r0, r1) = (rendered_columns(t, set), rendered_columns(t, set));
            let k0 = key(t);
            let k1 = sibling(t, k0);
            let (n0, n1) = (r0.len(), r1.len());
            let spec = json!({"nodes": [
                {"keys": names(n0), "own": [], "kind": 0, "rels": [{"name": "kids", "child": 1, "local": [n0], "many": shape % 6 == 1}]},
                {"keys": names(n1), "own": [n1], "kind": kind, "rels": []},
            ]});
            JsonLayout { columns: vec![[r0, vec![k0]].concat(), [r1, vec![k1]].concat()], spec: spec.to_string() }
        }
        3 => {
            let (r0, r1, r2) = (rendered_columns(t, set), rendered_columns(t, set), rendered_columns(t, set));
            let (k1, k2) = (key(t), key(t));
            let (n0, n1, n2) = (r0.len(), r1.len(), r2.len());
            let spec = json!({"nodes": [
                {"keys": names(n0), "own": [], "kind": 0, "rels": [{"name": "a", "child": 1, "local": [n0], "many": kind % 2 == 0}]},
                {"keys": names(n1), "own": [n1], "kind": kind, "rels": [{"name": "b", "child": 2, "local": [n1 + 1], "many": kind != 1}]},
                {"keys": names(n2), "own": [n2], "kind": kind, "rels": []},
            ]});
            JsonLayout {
                columns: vec![[r0, vec![k1]].concat(), [r1, vec![k1, k2]].concat(), [r2, vec![k2]].concat()],
                spec: spec.to_string(),
            }
        }
        4 => {
            let (r0, r1) = (rendered_columns(t, set), rendered_columns(t, set));
            let (ka, kb) = (key(t), key(t));
            let (n0, n1) = (r0.len(), r1.len());
            let spec = json!({"nodes": [
                {"keys": names(n0), "own": [], "kind": 0, "rels": [{"name": "kids", "child": 1, "local": [n0, n0 + 1], "many": kind != 2}]},
                {"keys": names(n1), "own": [n1, n1 + 1], "kind": kind, "rels": []},
            ]});
            JsonLayout { columns: vec![[r0, vec![ka, kb]].concat(), [r1, vec![ka, kb]].concat()], spec: spec.to_string() }
        }
        _ => {
            let (r0, r1, r2) = (rendered_columns(t, set), rendered_columns(t, set), rendered_columns(t, set));
            let (ka, kb) = (key(t), key(t));
            let (n0, n1, n2) = (r0.len(), r1.len(), r2.len());
            let spec = json!({"nodes": [
                {"keys": names(n0), "own": [], "kind": 0, "rels": [
                    {"name": "left", "child": 1, "local": [n0], "many": true},
                    {"name": "right", "child": 2, "local": [n0 + 1], "many": kind != 1},
                ]},
                {"keys": names(n1), "own": [n1], "kind": 0, "rels": []},
                {"keys": names(n2), "own": [n2], "kind": kind, "rels": []},
            ]});
            JsonLayout { columns: vec![[r0, vec![ka, kb]].concat(), [r1, vec![ka]].concat(), [r2, vec![kb]].concat()], spec: spec.to_string() }
        }
    }
}

/// Change one thing in a well-formed spec: what a peer that builds specs wrongly could send.
fn craft_spec(spec: &mut serde_json::Value, t: &mut Taker) {
    use serde_json::json;
    let Some(nodes) = spec["nodes"].as_array_mut() else {
        return;
    };
    let count = nodes.len();
    let at = t.below(count);
    let node = &mut nodes[at];
    match t.below(10) {
        0 => node["own"] = json!([]),
        1 => {
            // a key longer than the other side's
            if let Some(rel) = node["rels"].get_mut(0) {
                let extra = rel["local"][0].clone();
                if let Some(local) = rel["local"].as_array_mut() {
                    local.push(extra);
                }
            } else if let Some(own) = node["own"].as_array_mut() {
                own.push(json!(0));
            }
        }
        2 => node["own"] = json!([t.below(4) + 90]),
        3 => node["keys"] = json!([]),
        4 => {
            let child = t.below(count + 2);
            if let Some(rel) = node["rels"].get_mut(0) {
                rel["child"] = json!(child);
            }
        }
        5 => node["kind"] = json!(t.byte()),
        6 => node["rels"] = json!([]),
        7 => {
            if let Some(rel) = node["rels"].get(0).cloned() {
                node["rels"].as_array_mut().unwrap().push(rel);
            }
        }
        8 => node["own"] = json!([t.below(3)]),
        _ => {
            if let Some(rel) = node["rels"].get_mut(0) {
                rel["local"] = json!([t.below(4)]);
            }
        }
    }
}

fn row_description(columns: &[u32]) -> Vec<u8> {
    let mut body = (columns.len() as i16).to_be_bytes().to_vec();
    for (i, oid) in columns.iter().enumerate() {
        body.extend_from_slice(format!("col{i}").as_bytes());
        body.push(0);
        body.extend_from_slice(&[0; 6]);
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0]);
    }
    msg(b'T', &body)
}

/// `{"a":NaN}` is not JSON, but it is what Python's `json` writes and reads for a float: accepted
/// when the only thing wrong is a bare `NaN` / `Infinity` / `-Infinity`.
fn parses_as_json(text: &str) -> bool {
    if serde_json::from_str::<serde_json::Value>(text).is_ok() {
        return true;
    }
    let mut out = String::with_capacity(text.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut rest = text;
    while let Some(ch) = rest.chars().next() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        } else if ch == '"' {
            in_string = true;
            out.push(ch);
            rest = &rest[1..];
        } else if let Some(r) = rest.strip_prefix("-Infinity").or_else(|| rest.strip_prefix("Infinity")).or_else(|| rest.strip_prefix("NaN")) {
            out.push_str("null");
            rest = r;
        } else {
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    serde_json::from_str::<serde_json::Value>(&out).is_ok()
}

fn assert_json_output(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|e| panic!("the answer is not UTF-8 ({e})"));
    if text.starts_with('[') {
        assert!(parses_as_json(text), "an array that is not JSON: {text:.300}");
    } else {
        let value: serde_json::Value =
            serde_json::from_str(text).unwrap_or_else(|e| panic!("an answer that is neither an array nor JSON ({e}): {text:.300}"));
        assert!(value.is_object(), "an answer that is neither an array nor an envelope: {text:.200}");
    }
}

/// `find_json` through `ffi_conn_submit_json` / `ffi_conn_submit_pipeline_json` (or their combined
/// `_io` forms) over hand-framed replies: a spec shape, a column type set, then rows made of random
/// cells (well-typed, mutated, truncated, NULL, claimed lengths that are not there, wrong cell
/// counts, raw bytes), fed in random chunks, then EOF. A panic (which aborts the process across
/// the C ABI), a hang, or no answer at the end is a finding, and so is an answer that is neither an
/// array that parses as JSON nor a JSON object (an envelope or the unsupported marker).
///
/// byte 0: bits 0-2 spec shape (single node, root + one-to-many, root + to-one, three levels,
/// composite keys, a fan), bits 3-4 the `kind` of the child nodes, bit 5 the combined entries,
/// bit 6 a crafted spec (the shape's spec with one thing changed: a node without its own key, a
/// longer local key, a position past the columns, no names, a child that does not exist, ...);
/// byte 1: chunking; byte 2: the column type set; the rest feeds the rows.
pub fn run_jsonout(data: &[u8]) {
    let _ = jsonout_answer(data);
}

/// `run_jsonout`, returning the answer the connection gave (`None` for an input too short to mean anything).
pub fn jsonout_answer(data: &[u8]) -> Option<Vec<u8>> {
    use sqlahydrate::*;
    use std::collections::VecDeque;
    use std::ffi::CString;
    if data.len() < 3 {
        return None;
    }
    let shape = data[0] & 7;
    let kind = (data[0] >> 3) & 3;
    let combined = data[0] & 0x20 != 0;
    let mut chunker = Chunker::new(data[1]);
    let set = TYPE_SETS[usize::from(data[2]) % TYPE_SETS.len()];
    let mut t = Taker { data: &data[3..], at: 0 };
    let mut layout = json_layout(shape, kind, set, &mut t);
    if data[0] & 0x40 != 0 {
        let mut spec: serde_json::Value = serde_json::from_str(&layout.spec).expect("the layout's spec is JSON");
        craft_spec(&mut spec, &mut t);
        layout.spec = spec.to_string();
    }
    let statements = layout.columns.len();

    // replies: one group per Parse/Describe/Sync of the prepare, then the whole flight's answers
    let mut groups: VecDeque<Vec<u8>> = VecDeque::new();
    for columns in &layout.columns {
        let mut group = msg(b'1', &[]);
        group.extend(msg(b't', &0i16.to_be_bytes()));
        group.extend(if columns.is_empty() { msg(b'n', &[]) } else { row_description(columns) });
        group.extend(msg(b'Z', b"I"));
        groups.push_back(group);
    }
    let mut budget = 200usize;
    let mut execute = Vec::new();
    for columns in &layout.columns {
        execute.extend(msg(b'2', &[]));
        execute.extend(rows_for(&mut t, columns, &mut budget));
        execute.extend(msg(b'C', b"SELECT 1\0"));
    }
    execute.extend(msg(b'Z', b"I"));
    groups.push_back(execute);

    let dsn = CString::new("postgresql://u:pw@fuzz:1/d").unwrap();
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    assert!(!h.is_null());
    let mut len = 0usize;
    unsafe { ffi_conn_out(h, &mut len) };
    let g = greeting();
    let status = unsafe { ffi_conn_feed(h, g.as_ptr(), g.len()) };
    assert!(status & 2 != 0, "greeting must make the session ready");

    let mut io = [0usize; 8];
    let mut buf = vec![0u8; 256];
    io[4] = buf.as_mut_ptr() as usize;
    io[5] = buf.len();
    let spec = CString::new(layout.spec).unwrap();
    let sqls: Vec<String> = (0..statements).map(|i| format!("select s{i}")).collect();
    let (sql0, spec_ptr) = (CString::new(sqls[0].clone()).unwrap(), spec.as_ptr() as *const u8);
    let payload = CString::new(serde_json::Value::Array(sqls.iter().map(|s| serde_json::json!([s, null])).collect()).to_string()).unwrap();
    let mut status = unsafe {
        match (statements == 1, combined) {
            (true, false) => ffi_conn_submit_json(h, sql0.as_ptr() as *const u8, std::ptr::null(), 0, spec_ptr),
            (true, true) => ffi_conn_submit_json_io(h, sql0.as_ptr() as *const u8, std::ptr::null(), 0, spec_ptr, -1, io.as_mut_ptr()),
            (false, false) => ffi_conn_submit_pipeline_json(h, payload.as_ptr() as *const u8, 0, spec_ptr),
            (false, true) => ffi_conn_submit_pipeline_json_io(h, payload.as_ptr() as *const u8, 0, spec_ptr, -1, io.as_mut_ptr()),
        }
    };

    let mut answer: Option<Vec<u8>> = None;
    // what the engine wants written, and its answer, as the entries report them
    let collect = |status: i32, io: &[usize; 8], answer: &mut Option<Vec<u8>>| -> Vec<u8> {
        let mut written = Vec::new();
        if status & 4 != 0 {
            if combined {
                written = unsafe { std::slice::from_raw_parts(io[0] as *const u8, io[1]) }.to_vec();
            } else {
                let mut l = 0usize;
                let p = unsafe { ffi_conn_out(h, &mut l) };
                if !p.is_null() {
                    written = unsafe { std::slice::from_raw_parts(p, l) }.to_vec();
                }
            }
        }
        if status & 1 != 0 && answer.is_none() {
            let bytes = if combined {
                if io[3] == 0 {
                    buf[..io[2]].to_vec()
                } else {
                    unsafe { std::slice::from_raw_parts(io[3] as *const u8, io[2]) }.to_vec()
                }
            } else {
                let mut l = 0usize;
                let p = unsafe { ffi_conn_result(h, &mut l) };
                assert!(!p.is_null(), "result bit without a result");
                unsafe { std::slice::from_raw_parts(p, l) }.to_vec()
            };
            assert_json_output(&bytes);
            *answer = Some(bytes);
        }
        written
    };
    let mut written = collect(status, &io, &mut answer);
    while answer.is_none() {
        let syncs = split_frontend(&written).iter().filter(|tag| **tag == b'S').count();
        written.clear();
        if syncs == 0 {
            break;
        }
        let mut reply = Vec::new();
        for _ in 0..syncs {
            match groups.pop_front() {
                Some(group) => reply.extend(group),
                None => break,
            }
        }
        if reply.is_empty() {
            break;
        }
        for piece in chunker.split(&reply) {
            status = unsafe {
                if combined {
                    ffi_conn_feed_io(h, piece.as_ptr(), piece.len() as i32, -1, io.as_mut_ptr())
                } else {
                    ffi_conn_feed(h, piece.as_ptr(), piece.len())
                }
            };
            written.extend(collect(status, &io, &mut answer));
        }
    }
    if answer.is_none() {
        status = unsafe { ffi_conn_eof(h) };
        let mut l = 0usize;
        if status & 1 != 0 {
            let p = unsafe { ffi_conn_result(h, &mut l) };
            assert!(!p.is_null());
            let bytes = unsafe { std::slice::from_raw_parts(p, l) }.to_vec();
            assert_json_output(&bytes);
            answer = Some(bytes);
        }
        assert!(answer.is_some(), "no answer after EOF (status {status})");
        assert!(status & 8 != 0);
    }
    unsafe { ffi_conn_free(h) };
    answer
}

/// The tags of the frontend messages in `bytes` (a partial last message is ignored).
fn split_frontend(mut bytes: &[u8]) -> Vec<u8> {
    let mut tags = Vec::new();
    while bytes.len() >= 5 {
        let len = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
        if bytes.len() < 1 + len {
            break;
        }
        tags.push(bytes[0]);
        bytes = &bytes[1 + len..];
    }
    tags
}

/// The `unnest_encode` target: a batch of JSON columns for up to four column types (see
/// `sqlahydrate::fuzz_unnest`): never a panic, never more bytes than the input can explain, and
/// the same bytes as the per-cell conversion wherever that accepts the batch.
pub fn run_unnest(data: &[u8]) {
    sqlahydrate::fuzz_unnest(data);
}
