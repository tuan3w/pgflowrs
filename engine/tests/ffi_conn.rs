//! The public `ffi_conn_*` C functions, called from Rust against a real server
//! (`PGFLOWRS_TEST_DSN`): the blocking mode (`ffi_conn_connect` + `exec_query` /
//! `exec_many`) and the caller-owned-socket mode (`open`/`feed`/`out`/`submit`/
//! `result`/`finish`/`eof`/`terminate`) the asyncio driver uses.
mod common;

use std::ffi::{CStr, CString};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use common::{conn_config, parse_config, Plan, Rng};
use serde_json::{json, Value};
use sqlahydrate::*;

const ST_RESULT: i32 = 1;
const ST_READY: i32 = 2;
const ST_OUT: i32 = 4;
const ST_FAILED: i32 = 8;

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

fn take_string(p: *mut u8) -> Option<String> {
    if p.is_null() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(p as *const std::os::raw::c_char) }.to_str().unwrap().to_string();
    unsafe { ffi_free_string(p) };
    Some(s)
}

fn json_of(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("not JSON ({e}): {s}"))
}

// -- blocking mode ------------------------------------------------------------------------------------

struct Blocking(*mut FfiConn);

impl Blocking {
    /// The connect error's message.
    fn connect(dsn: &str) -> Result<Blocking, String> {
        Blocking::connect_with(dsn, None).map_err(|e| e["error"]["message"].as_str().unwrap().to_string())
    }

    /// The whole error envelope of a failed connect.
    fn connect_with(dsn: &str, params: Option<&str>) -> Result<Blocking, Value> {
        let dsn = c(dsn);
        let params = params.map(c);
        let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_connect(dsn.as_ptr() as *const u8, p, &mut err) };
        if h.is_null() {
            return Err(json_of(&take_string(err).expect("an error envelope")));
        }
        Ok(Blocking(h))
    }

    fn query(&mut self, sql: &str, params: Option<&str>) -> Value {
        let sql = c(sql);
        let params = params.map(c);
        let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        let out = unsafe { ffi_conn_exec_query(self.0, sql.as_ptr() as *const u8, p) };
        json_of(&take_string(out).expect("an envelope"))
    }

    fn many(&mut self, sql: &str, columns: &str) -> Value {
        let sql = c(sql);
        let cols = c(columns);
        let out = unsafe { ffi_conn_exec_many(self.0, sql.as_ptr() as *const u8, cols.as_ptr() as *const u8) };
        json_of(&take_string(out).expect("an envelope"))
    }

    fn ok(&mut self, sql: &str, params: Option<&str>) -> Value {
        let v = self.query(sql, params);
        assert!(v.get("error").is_none(), "{sql}: {v}");
        v
    }

    fn rows(&mut self, sql: &str) -> Value {
        self.ok(sql, None)["rows"].clone()
    }

    /// The envelope exactly as the engine wrote it, to pin the bytes of the fast paths.
    fn raw(&mut self, sql: &str) -> String {
        let sql = c(sql);
        take_string(unsafe { ffi_conn_exec_query(self.0, sql.as_ptr() as *const u8, std::ptr::null()) }).expect("an envelope")
    }

    fn rows_with(&mut self, sql: &str, params: &str) -> Value {
        self.ok(sql, Some(params))["rows"].clone()
    }
}

impl Drop for Blocking {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.0) };
    }
}

#[test]
fn blocking_select_with_typed_parameters() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let v = c.ok("select $1::int4 as a, $2::text as b, $3::int8 as c, $4::bool as d, $5::float8 as e", Some(r#"[1, "x", null, true, 1.5]"#));
    assert_eq!(v["columns"], json!([{"name":"a","oid":23},{"name":"b","oid":25},{"name":"c","oid":20},{"name":"d","oid":16},{"name":"e","oid":701}]));
    assert_eq!(v["rows"], json!([[1, "x", null, true, 1.5]]));
    assert_eq!(v["rows_affected"], 1);
    // No parameters, null parameter pointer.
    let v = c.ok("select 2::int2", None);
    assert_eq!(v["rows"], json!([[2]]));
}

#[test]
fn blocking_error_envelope_carries_sqlstate_and_exact_message() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let v = c.query("select * from qa_no_such_table", None);
    assert_eq!(
        v,
        json!({"error": {
            "message": "db error: ERROR: relation \"qa_no_such_table\" does not exist",
            "sqlstate": "42P01",
            "severity": "ERROR",
            "message_primary": "relation \"qa_no_such_table\" does not exist"
        }})
    );
    let v = c.query("select 1/0", None);
    assert_eq!(v["error"]["sqlstate"], "22012");
    assert_eq!(v["error"]["message"], "db error: ERROR: division by zero");
    // Still usable.
    assert_eq!(c.rows("select 5::int4"), json!([[5]]));
}

#[test]
fn blocking_bad_inputs_become_envelopes_not_crashes() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let bad_utf8 = CString::new(vec![b's', b'e', 0xff, 0xfe]).unwrap();
    let out = unsafe { ffi_conn_exec_query(c.0, bad_utf8.as_ptr() as *const u8, std::ptr::null()) };
    assert_eq!(json_of(&take_string(out).unwrap()), json!({"error": {"message": "sql is not valid UTF-8"}}));
    let sql = c_str("select 1");
    let out = unsafe { ffi_conn_exec_query(c.0, sql.as_ptr() as *const u8, bad_utf8.as_ptr() as *const u8) };
    assert_eq!(json_of(&take_string(out).unwrap()), json!({"error": {"message": "params is not valid UTF-8"}}));
    // Unparseable parameter JSON counts as no parameters.
    let v = c.query("select 3::int4", Some("not json"));
    assert_eq!(v["rows"], json!([[3]]));
    // Wrong parameter count is an error on the statement.
    let v = c.query("select $1::int4", Some("[]"));
    assert!(v["error"]["message"].as_str().unwrap().contains("expected 1 parameters but got 0"), "{v}");
    assert_eq!(c.rows("select 4::int4"), json!([[4]]));
}

fn c_str(s: &str) -> CString {
    c(s)
}

#[test]
fn blocking_connect_failures_report_the_reason() {
    let dsn = need_db!();
    let mut config = parse_config(&dsn);
    config.password("not-the-password");
    let user = config.get_user().unwrap().to_string();
    let probe = Blocking::connect(&dsn).unwrap();
    drop(probe);
    // Build a DSN string with the wrong password.
    let host = match &config.get_hosts()[0] {
        tokio_postgres::config::Host::Tcp(h) => h.clone(),
        _ => unreachable!(),
    };
    let port = config.get_ports()[0];
    let db = config.get_dbname().unwrap_or("postgres").to_string();
    let bad = format!("postgresql://{user}:not-the-password@{host}:{port}/{db}");
    match Blocking::connect(&bad) {
        Ok(_) => eprintln!("NOTE: server trusts this client; wrong-password check skipped"),
        Err(e) => assert_eq!(e, format!("connect: db error: FATAL: password authentication failed for user \"{user}\"")),
    }
    let e = Blocking::connect("postgresql://u@127.0.0.1:1/db").err().unwrap();
    assert!(e.starts_with("connect: "), "{e}");
    let e = Blocking::connect("this is not a dsn=").err().unwrap();
    assert!(e.starts_with("connect: "), "{e}");
}

#[test]
fn blocking_connect_failures_carry_the_servers_fields_and_require_auth_is_honoured() {
    let dsn = need_db!();
    let config = parse_config(&dsn);
    let user = config.get_user().unwrap().to_string();
    let host = match &config.get_hosts()[0] {
        tokio_postgres::config::Host::Tcp(h) => h.clone(),
        _ => unreachable!(),
    };
    let port = config.get_ports()[0];
    let db = config.get_dbname().unwrap_or("postgres").to_string();
    let password = config.get_password().map(|p| String::from_utf8_lossy(p).into_owned());
    // A database that does not exist: 3D000, with the server's own fields.
    let missing = format!("postgresql://{user}:{}@{host}:{port}/qa_no_such_db", password.as_deref().unwrap_or(""));
    let e = Blocking::connect_with(&missing, None).err().expect("a missing database fails");
    assert_eq!(e["error"]["sqlstate"], "3D000", "{e}");
    assert_eq!(e["error"]["severity"], "FATAL");
    assert_eq!(e["error"]["message_primary"], "database \"qa_no_such_db\" does not exist");
    assert!(e["error"]["message"].as_str().unwrap().starts_with("connect: db error: FATAL: database"));
    // A wrong password: 28P01 (a server that trusts the client cannot show it).
    let bad = format!("postgresql://{user}:not-the-password@{host}:{port}/{db}");
    match Blocking::connect_with(&bad, None) {
        Ok(_) => eprintln!("NOTE: server trusts this client; wrong-password check skipped"),
        Err(e) => {
            assert_eq!(e["error"]["sqlstate"], "28P01", "{e}");
            assert_eq!(e["error"]["severity"], "FATAL");
        }
    }
    // require_auth: the method the server asks for is accepted, any other is refused by the
    // client with no SQLSTATE; the connection works either way it is listed.
    let good = format!("postgresql://{user}:{}@{host}:{port}/{db}", password.as_deref().unwrap_or(""));
    let wanted = |value: &str| format!(r#"[["require_auth","{value}"]]"#);
    let all = Blocking::connect_with(&good, Some(&wanted("password,md5,scram-sha-256,none")));
    assert!(all.is_ok(), "{:?}", all.err());
    let refused = Blocking::connect_with(&good, Some(&wanted("md5,password"))).err();
    if let Some(e) = refused {
        assert_eq!(e["error"]["sqlstate"], "", "{e}");
        let text = e["error"]["message"].as_str().unwrap();
        assert!(text.contains("require_auth=md5,password"), "{text}");
    } else {
        eprintln!("NOTE: server asks for md5 or a cleartext password; require_auth refusal skipped");
    }
}

#[test]
fn blocking_transaction_control_and_executemany() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    c.ok("create temp table em(a int4, b text, c numeric, d bool)", None);
    c.ok("begin", None);
    assert_eq!(c.ok("insert into em values (1, 'x', 1.5, true)", None)["rows_affected"], 1);
    c.ok("rollback", None);
    assert_eq!(c.rows("select count(*)::int4 from em"), json!([[0]]));
    c.ok("begin", None);
    c.ok("insert into em values (1, 'x', 1.5, true)", None);
    c.ok("commit", None);
    assert_eq!(c.rows("select count(*)::int4 from em"), json!([[1]]));

    // 3 rows: multi-row statement; 7: still multi-row; 8, 100: unnest form. Same results.
    for n in [3usize, 7, 8, 9, 100] {
        c.ok("delete from em", None);
        let a: Vec<Value> = (0..n).map(|i| json!(i)).collect();
        let b: Vec<Value> = (0..n).map(|i| if i % 3 == 0 { Value::Null } else { json!(format!("s{i}")) }).collect();
        let cc: Vec<Value> = (0..n).map(|i| json!(format!("{}.25", i))).collect();
        let d: Vec<Value> = (0..n).map(|i| json!(i % 2 == 0)).collect();
        let cols = json!([a, b, cc, d]).to_string();
        let v = c.many("insert into em (a, b, c, d) values ($1, $2, $3, $4)", &cols);
        assert!(v.get("error").is_none(), "n={n}: {v}");
        assert_eq!(v["rows_affected"], n, "n={n}");
        let rows = c.rows("select a, b, c::text, d from em order by a");
        let expected: Vec<Value> = (0..n)
            .map(|i| json!([i, if i % 3 == 0 { Value::Null } else { json!(format!("s{i}")) }, format!("{i}.25"), i % 2 == 0]))
            .collect();
        assert_eq!(rows, Value::Array(expected), "n={n}");
    }
}

#[test]
fn blocking_executemany_falls_back_when_the_unnest_form_does_not_fit() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    c.ok("create temp table em2(a int4 primary key, b text default 'dflt', c int4)", None);
    // A DEFAULT inside the row, a number for a text column, and an ON CONFLICT tail.
    let n = 12;
    let a: Vec<Value> = (0..n).map(|i| json!(i)).collect();
    let v = c.many("insert into em2 (a, b) values ($1, DEFAULT)", &json!([a.clone()]).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(c.rows("select count(*)::int4 from em2 where b = 'dflt'"), json!([[n]]));
    let nums: Vec<Value> = (0..n).map(|i| json!(i * 10)).collect();
    let v = c.many("insert into em2 (a, c) values ($1, $2) on conflict (a) do update set c = excluded.c", &json!([a.clone(), nums]).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(v["rows_affected"], n);
    assert_eq!(c.rows("select sum(c)::int4 from em2"), json!([[(0..n).map(|i| i * 10).sum::<i32>()]]));
    // Numbers into a text column: not representable as text array elements, per-row binder handles it.
    c.ok("create temp table em3(a int4, t text)", None);
    let t: Vec<Value> = (0..n).map(|i| json!(i)).collect();
    let v = c.many("insert into em3 (a, t) values ($1, $2)", &json!([a, t]).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(c.rows("select count(*)::int4 from em3"), json!([[n]]));
}

#[test]
fn blocking_executemany_rejects_malformed_payloads() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    c.ok("create temp table em4(a int4, b int4)", None);
    let sql = "insert into em4 values ($1, $2)";
    assert_eq!(c.many(sql, "[[1,2],[3]]"), json!({"error": {"message": "executemany rows differ in length"}}));
    assert_eq!(c.many(sql, "[]"), json!({"error": {"message": "executemany with no rows"}}));
    assert_eq!(c.many(sql, "[[],[]]"), json!({"error": {"message": "executemany with no rows"}}));
    let e = c.many(sql, "not json");
    assert!(e["error"]["message"].as_str().unwrap().starts_with("rows json: "), "{e}");
    let e = c.many("insert into em4 select $1, $2", "[[1,2],[3,4]]");
    assert_eq!(e, json!({"error": {"message": "executemany batching needs a VALUES clause"}}));
    // Same malformed shape on the unnest-sized path.
    let nine: Vec<i32> = (0..9).collect();
    let e = c.many("insert into em4 select $1, $2", &json!([nine.clone(), nine]).to_string());
    assert_eq!(e, json!({"error": {"message": "executemany batching needs a VALUES clause"}}));
    // A failing row fails the whole statement with the server's SQLSTATE.
    let e = c.many("insert into em4 values ($1, $2)", r#"[[1,2],["x","y"]]"#);
    assert!(e.get("error").is_some(), "{e}");
    assert_eq!(c.rows("select count(*)::int4 from em4"), json!([[0]]));
}

#[test]
fn blocking_parameter_binding_fallbacks() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    // A null in a bare SELECT cannot be inferred: rolled back and re-prepared as text.
    let v = c.ok("select $1 as x", Some("[null]"));
    assert_eq!(v["rows"], json!([[null]]));
    // A number against a text-declared placeholder re-prepares with the value's type.
    let v = c.ok("select $1::text as x", Some("[5]"));
    assert_eq!(v["rows"], json!([["5"]]));
    // A parameter whose context gives no type (42P18) is retried with TEXT declared.
    let v = c.ok("select to_jsonb($1::text) as x", Some(r#"["a"]"#));
    assert_eq!(v["rows"], json!([["a"]]));
    let v = c.ok("select $1 || 'z' as x", Some(r#"["a"]"#));
    assert_eq!(v["rows"], json!([["az"]]));
    // The statement cache: same text twice, then after DDL.
    for _ in 0..3 {
        assert_eq!(c.rows("select 1::int4 + 1"), json!([[2]]));
    }
    c.ok("create temp table pf(a int)", None);
    c.ok("insert into pf values ($1)", Some("[1]"));
    c.ok("alter table pf alter column a type text", None);
    assert_eq!(c.rows("select a from pf"), json!([["1"]]));
}

#[test]
fn blocking_large_results_and_values() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let v = c.ok("select g::int4, md5(g::text) from generate_series(1, 50000) g", None);
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 50_000);
    assert_eq!(rows[49_999][0], 50_000);
    assert_eq!(v["rows_affected"], 50_000);
    let v = c.ok("select repeat('é', 1000000)", None);
    assert_eq!(v["rows"][0][0].as_str().unwrap().chars().count(), 1_000_000);
}

#[test]
fn blocking_value_rendering_matrix() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let v = c.ok(
        "select 1::int2, 2::int4, 3::int8, 1.5::float4, 2.25::float8, 'NaN'::float8, 123.4500::numeric(10,4), \
         'a\"b\\c\nd'::text, true, null::bool, '2020-01-02'::date, '03:04:05.5'::time, \
         '2020-01-02 03:04:05'::timestamp, '2020-01-02 03:04:05+02'::timestamptz, \
         'ab9fe3a0-0000-4000-8000-000000000001'::uuid, '{\"a\": [1, 2.5, null]}'::jsonb, '\\xdeadbeef'::bytea, \
         array[1,2,null]::int4[], '1 day 02:03:04'::interval, 'infinity'::date, '0001-01-01'::date, '10000-01-01'::date",
        None,
    );
    let r = &v["rows"][0];
    assert_eq!(r[0], 1);
    assert_eq!(r[1], 2);
    assert_eq!(r[2], 3);
    assert_eq!(r[3], 1.5);
    assert_eq!(r[4], 2.25);
    assert_eq!(r[5], Value::Null, "non-finite floats render as null");
    assert_eq!(r[6], "123.4500");
    assert_eq!(r[7], "a\"b\\c\nd");
    assert_eq!(r[8], true);
    assert_eq!(r[9], Value::Null);
    assert_eq!(r[10], "2020-01-02");
    assert_eq!(r[11], "03:04:05.500000");
    assert_eq!(r[12], "2020-01-02T03:04:05");
    assert_eq!(r[13], "2020-01-02T01:04:05Z");
    assert_eq!(r[14], "ab9fe3a0000040008000000000000001");
    assert_eq!(r[15], json!({"a": [1, 2.5, null]}));
    assert_eq!(r[16], "deadbeef");
    assert_eq!(r[17], json!([1, 2, null]));
    assert_eq!(r[18], "1 day 02:03:04");
}

// -- async mode (caller owns the socket) ----------------------------------------------------------------

struct Pump {
    h: *mut FfiConn,
    stream: TcpStream,
    plan: Plan,
    rng: Rng,
    buf: Vec<u8>,
    status: i32,
}

impl Pump {
    fn open(dsn: &str, plan: Plan) -> Pump {
        let mut err: *mut u8 = std::ptr::null_mut();
        let dsn_c = c(dsn);
        let h = unsafe { ffi_conn_open(dsn_c.as_ptr() as *const u8, std::ptr::null(), &mut err) };
        assert!(!h.is_null(), "{:?}", take_string(err));
        let target = json_of(&take_string(unsafe { ffi_conn_target(h) }).unwrap());
        let host = target["targets"][0]["host"].as_str().unwrap().to_string();
        let port = target["targets"][0]["port"].as_u64().unwrap() as u16;
        let stream = TcpStream::connect((host.as_str(), port)).unwrap();
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        let mut p = Pump { h, stream, plan, rng: Rng(plan.seed()), buf: vec![0; 65536], status: 0 };
        p.status = unsafe { ffi_conn_feed(h, [].as_ptr(), 0) };
        assert_eq!(p.status & ST_READY, 0);
        assert_ne!(p.status & ST_OUT, 0, "the startup message waits to be written");
        p.flush();
        while p.status & (ST_READY | ST_FAILED) == 0 {
            p.read_and_feed();
        }
        p
    }

    fn flush(&mut self) {
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_out(self.h, &mut len) };
        if ptr.is_null() {
            assert_eq!(len, 0);
            return;
        }
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
        let _ = self.stream.write_all(&bytes);
    }

    /// One socket read, fed to the engine in the plan's pieces (flushing what it wants sent after each).
    fn read_and_feed(&mut self) {
        let n = self.stream.read(&mut self.buf).unwrap_or(0);
        if n == 0 {
            self.status = unsafe { ffi_conn_eof(self.h) };
            self.flush();
            return;
        }
        let data = self.buf[..n].to_vec();
        for piece in self.plan.split(&mut self.rng, &data) {
            self.status = unsafe { ffi_conn_feed(self.h, piece.as_ptr(), piece.len()) };
            self.flush();
        }
    }

    fn take_result(&mut self) -> Option<String> {
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_result(self.h, &mut len) };
        if ptr.is_null() {
            assert_eq!(len, 0);
            return None;
        }
        self.status &= !ST_RESULT;
        Some(String::from_utf8(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()).unwrap())
    }

    fn submit(&mut self, sql: &str, params: Option<&str>, begin: bool, many: bool, defer: bool) -> i32 {
        let sql = c(sql);
        let params = params.map(c);
        let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        self.status = unsafe { ffi_conn_submit(self.h, sql.as_ptr() as *const u8, p, begin as i32, many as i32, defer as i32) };
        self.flush();
        self.status
    }

    fn wait_result(&mut self) -> String {
        while self.status & ST_RESULT == 0 {
            assert_eq!(self.status & ST_FAILED, 0, "connection failed with no result: {:?}", self.failure());
            self.read_and_feed();
        }
        self.take_result().expect("result bit set")
    }

    fn run(&mut self, sql: &str, params: Option<&str>) -> String {
        self.submit(sql, params, false, false, false);
        self.wait_result()
    }

    fn run_json(&mut self, sql: &str, params: Option<&str>) -> Value {
        json_of(&self.run(sql, params))
    }

    fn finish(&mut self) -> String {
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_finish(self.h, &mut len) };
        String::from_utf8(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()).unwrap()
    }

    fn failure(&self) -> Option<String> {
        take_string(unsafe { ffi_conn_failure(self.h) }).map(|s| json_of(&s)["error"]["message"].as_str().unwrap().to_string())
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.h) };
    }
}

#[test]
fn async_open_target_and_handshake_status_bits() {
    let dsn = need_db!();
    let p = Pump::open(&dsn, Plan::Whole);
    assert_ne!(p.status & ST_READY, 0);
    assert_eq!(p.status & ST_FAILED, 0);
    assert_eq!(p.status & ST_RESULT, 0);
    assert!(p.failure().is_none());
}

#[test]
fn async_target_describes_tcp_unix_and_timeouts() {
    let t = |dsn: &str| {
        let dsn = c(dsn);
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
        assert!(!h.is_null(), "{:?}", take_string(err));
        let v = json_of(&take_string(unsafe { ffi_conn_target(h) }).unwrap());
        unsafe { ffi_conn_free(h) };
        v
    };
    let v = t("postgresql://u@dbhost:6543/db");
    assert_eq!((&v["targets"][0]["host"], &v["targets"][0]["port"]), (&json!("dbhost"), &json!(6543)));
    // tokio-postgres turns keepalives on by default: 2 hours idle, the OS decides the rest.
    assert_eq!(v["keepalive"], json!({"idle": 7200, "interval": null, "retries": null}));
    assert!(v.get("connect_timeout_ms").is_none() && v.get("tcp_user_timeout_ms").is_none());
    assert!(t("postgresql://u@dbhost/db?keepalives=0").get("keepalive").is_none());
    assert_eq!(t("postgresql://u@dbhost/db")["targets"][0]["port"], 5432);
    assert_eq!(t("host=/var/run/postgresql port=5433 user=u dbname=d")["targets"][0]["unix"], "/var/run/postgresql/.s.PGSQL.5433");
    let v = t("postgresql://u@h:1/db?connect_timeout=7&tcp_user_timeout=3000");
    assert_eq!(v["connect_timeout_ms"], 7000);
    assert_eq!(v["tcp_user_timeout_ms"], 3000);
    let v = t("postgresql://u@h:1/db?keepalives_idle=11&keepalives_interval=5&keepalives_retries=3");
    assert_eq!(v["keepalive"], json!({"idle": 11, "interval": 5, "retries": 3}));
    // Startup parameters from the JSON argument.
    let dsn = c("postgresql://u@h:1/db");
    let params = c(r#"[["application_name","qa-app"],["search_path","qa_schema"]]"#);
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, params.as_ptr() as *const u8, &mut err) };
    assert!(!h.is_null(), "{:?}", take_string(err));
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_out(h, &mut len) };
    let startup = String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(ptr, len) }).to_string();
    assert!(startup.contains("application_name\0qa-app\0"), "{startup:?}");
    assert!(startup.contains("options\0-csearch_path=qa_schema\0"), "{startup:?}");
    unsafe { ffi_conn_free(h) };
}

#[test]
fn async_open_rejects_bad_arguments() {
    let open = |dsn: &str, params: Option<&str>| {
        let dsn = c(dsn);
        let params = params.map(c);
        let mut err: *mut u8 = std::ptr::null_mut();
        let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, p, &mut err) };
        assert!(h.is_null());
        json_of(&take_string(err).unwrap())["error"]["message"].as_str().unwrap().to_string()
    };
    assert!(open("postgresql://", None).starts_with("connect: "));
    assert!(open("postgresql://u@h/db", Some("not json")).starts_with("params json: "));
    assert!(open("postgresql://u@h/db", Some(r#"[["bogus","x"]]"#)).contains("unsupported startup parameter bogus"));
    assert!(open("postgresql://u@h/db", Some(r#"[["a"]]"#)).starts_with("params json: "));
    unsafe { ffi_conn_free(std::ptr::null_mut()) };
    unsafe { ffi_free_string(std::ptr::null_mut()) };
}

#[test]
fn async_submit_result_protocol() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let status = p.submit("select $1::int4 as a, 'x'::text as b", Some("[7]"), false, false, false);
    assert_eq!(status & ST_RESULT, 0, "nothing can be done before the server replies");
    let v = json_of(&p.wait_result());
    assert_eq!(v["rows"], json!([[7, "x"]]));
    assert_eq!(v["rows_affected"], 1);
    // The result is handed out once.
    assert!(p.take_result().is_none());
    assert_eq!(p.status & ST_FAILED, 0);
    // Several statements in a row, including an error.
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
    let e = p.run_json("select * from qa_nope", None);
    assert_eq!(e["error"]["sqlstate"], "42P01");
    assert_eq!(p.run_json("select 2::int4", None)["rows"], json!([[2]]));
    assert!(p.failure().is_none());
}

#[test]
fn async_second_submit_while_one_is_in_flight_is_refused() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.submit("select pg_sleep(0.2), 1::int4", None, false, false, false);
    let status = p.submit("select 2::int4", None, false, false, false);
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"a statement is already in flight"}}"#);
    // The first statement is unaffected.
    let v = json_of(&p.wait_result());
    assert_eq!(v["rows"][0][1], 1);
    assert_eq!(p.run_json("select 3::int4", None)["rows"], json!([[3]]));
}

#[test]
fn async_submit_rejects_bad_utf8() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let bad = CString::new(vec![0xffu8, 0xfe]).unwrap();
    let ok = c("select 1");
    let status = unsafe { ffi_conn_submit(p.h, bad.as_ptr() as *const u8, std::ptr::null(), 0, 0, 0) };
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"sql is not valid UTF-8"}}"#);
    let status = unsafe { ffi_conn_submit(p.h, ok.as_ptr() as *const u8, bad.as_ptr() as *const u8, 0, 0, 0) };
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"params is not valid UTF-8"}}"#);
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
}

#[test]
fn async_begin_flag_pipelines_begin_with_the_statement() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table ab(a int)", None);
    // With begin, the insert runs inside a transaction: the ROLLBACK undoes it.
    p.submit("insert into ab values ($1)", Some("[1]"), true, false, false);
    assert!(json_of(&p.wait_result()).get("error").is_none());
    p.run("rollback", None);
    assert_eq!(p.run_json("select count(*)::int4 from ab", None)["rows"], json!([[0]]));
    // Without begin it autocommits and survives a ROLLBACK.
    p.run("insert into ab values (2)", None);
    p.run("rollback", None);
    assert_eq!(p.run_json("select count(*)::int4 from ab", None)["rows"], json!([[1]]));
    // A failing statement after begin leaves the transaction aborted until rollback.
    p.submit("select 1/0", None, true, false, false);
    assert_eq!(json_of(&p.wait_result())["error"]["sqlstate"], "22012");
    let e = p.run_json("select 1", None);
    assert_eq!(e["error"]["sqlstate"], "25P02");
    p.run("rollback", None);
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
}

#[test]
fn async_executemany_flag() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table am(a int4, b text)", None);
    for n in [2usize, 8, 50] {
        let a: Vec<i32> = (0..n as i32).collect();
        let b: Vec<String> = a.iter().map(|i| format!("v{i}")).collect();
        p.submit("insert into am values ($1, $2)", Some(&json!([a, b]).to_string()), false, true, false);
        let v = json_of(&p.wait_result());
        assert_eq!(v["rows_affected"], n, "{v}");
    }
    assert_eq!(p.run_json("select count(*)::int4 from am", None)["rows"], json!([[60]]));
}

#[test]
fn async_defer_flag_leaves_large_renders_to_finish() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let q = |rows: usize, cols: usize| {
        let sel: Vec<String> = (0..cols).map(|i| format!("g + {i}")).collect();
        format!("select {} from generate_series(1, {rows}) g", sel.join(", "))
    };
    // 999 cells: rendered in place. 1000 cells: deferred. (DEFER_CELLS = 1000, rows x columns.)
    for (rows, cols, deferred) in [(999usize, 1usize, false), (1000, 1, true), (500, 2, true), (499, 2, false), (2000, 3, true), (1, 1, false)] {
        let sql = q(rows, cols);
        let reference = p.run(&sql, None);
        assert!(!reference.contains("deferred"));
        p.submit(&sql, None, false, false, true);
        let r = p.wait_result();
        if deferred {
            assert_eq!(r, r#"{"deferred":true}"#, "{rows}x{cols}");
            let full = p.finish();
            assert_eq!(full, reference, "{rows}x{cols}: finish renders what an undeferred run does");
            let again = p.finish();
            assert_eq!(again, r#"{"error":{"message":"no deferred result"}}"#, "finish consumes the deferred rows");
        } else {
            assert_eq!(r, reference, "{rows}x{cols}");
        }
    }
    // Without the defer flag nothing is ever deferred, whatever the size.
    let r = p.run(&q(5000, 2), None);
    assert!(r.starts_with("{\"columns\""));
    // A new submit drops an unclaimed deferred result.
    p.submit(&q(2000, 1), None, false, false, true);
    assert_eq!(p.wait_result(), r#"{"deferred":true}"#);
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
    assert_eq!(p.finish(), r#"{"error":{"message":"no deferred result"}}"#);
    // An error is never deferred.
    p.submit("select 1/(g - 1500) from generate_series(1, 2000) g", None, false, false, true);
    assert_eq!(json_of(&p.wait_result())["error"]["sqlstate"], "22012");
}

#[test]
fn async_eof_mid_statement_gives_a_clean_error_envelope() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let status = p.submit("select pg_sleep(5)", None, false, false, false);
    assert_eq!(status & ST_RESULT, 0);
    let status = unsafe { ffi_conn_eof(p.h) };
    assert_ne!(status & ST_RESULT, 0);
    assert_ne!(status & ST_FAILED, 0);
    assert_eq!(status & ST_READY, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"connection closed","sqlstate":""}}"#);
    assert_eq!(p.failure().as_deref(), Some("connection closed"));
    // Later statements fail at once with the same error; terminate sends nothing.
    let status = p.submit("select 1", None, false, false, false);
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"connection closed","sqlstate":""}}"#);
    let status = unsafe { ffi_conn_terminate(p.h) };
    assert_eq!(status & ST_OUT, 0);
    // Calling eof again is harmless.
    let again = unsafe { ffi_conn_eof(p.h) };
    assert_ne!(again & ST_FAILED, 0);
}

#[test]
fn async_eof_when_idle_and_during_startup() {
    let dsn = need_db!();
    let p = Pump::open(&dsn, Plan::Whole);
    let status = unsafe { ffi_conn_eof(p.h) };
    assert_eq!(status & ST_RESULT, 0);
    assert_ne!(status & ST_FAILED, 0);
    // EOF before the handshake completes.
    let dsn_c = c(&dsn);
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn_c.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    let status = unsafe { ffi_conn_eof(h) };
    assert_ne!(status & ST_FAILED, 0);
    assert_eq!(status & ST_READY, 0);
    assert_eq!(
        json_of(&take_string(unsafe { ffi_conn_failure(h) }).unwrap()),
        json!({"error": {"message": "connection closed", "sqlstate": ""}})
    );
    unsafe { ffi_conn_free(h) };
}

#[test]
fn async_terminate_queues_x_and_server_closes() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let status = unsafe { ffi_conn_terminate(p.h) };
    assert_ne!(status & ST_OUT, 0);
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_out(p.h, &mut len) };
    assert_eq!(unsafe { std::slice::from_raw_parts(ptr, len) }, &[b'X', 0, 0, 0, 4]);
    p.stream.write_all(&[b'X', 0, 0, 0, 4]).unwrap();
    // The server hangs up: the next read is EOF.
    p.read_and_feed();
    assert_ne!(p.status & ST_FAILED, 0);
}

fn pid_of(p: &mut Pump) -> i64 {
    let v = p.run_json("select pg_backend_pid()::int8", None);
    v["rows"][0][0].as_i64().unwrap()
}

fn kill(dsn: &str, pid: i64) {
    let mut other = Blocking::connect(dsn).unwrap();
    let v = other.ok(&format!("select pg_terminate_backend({pid})"), None);
    assert_eq!(v["rows"], json!([[true]]));
}

#[test]
fn async_server_terminates_an_idle_connection() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let pid = pid_of(&mut p);
    kill(&dsn, pid);
    while p.status & ST_FAILED == 0 {
        p.read_and_feed();
    }
    assert_eq!(p.status & ST_RESULT, 0);
    assert_eq!(p.failure().as_deref(), Some("db error: FATAL: terminating connection due to administrator command"));
    let status = p.submit("select 1", None, false, false, false);
    assert_ne!(status & ST_RESULT, 0);
    let e = json_of(&p.take_result().unwrap());
    assert_eq!(e["error"]["message"], "db error: FATAL: terminating connection due to administrator command");
}

#[test]
fn async_server_terminates_a_busy_connection() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let pid = pid_of(&mut p);
    p.submit("select pg_sleep(30)", None, false, false, false);
    let killer = std::thread::spawn({
        let dsn = dsn.clone();
        move || {
            std::thread::sleep(Duration::from_millis(300));
            kill(&dsn, pid);
        }
    });
    let e = json_of(&p.wait_result());
    killer.join().unwrap();
    assert_eq!(e["error"]["sqlstate"], "57P01");
    assert_eq!(e["error"]["message"], "db error: FATAL: terminating connection due to administrator command");
    assert_ne!(p.status & ST_FAILED, 0);
}

fn ffi_corpus() -> Vec<(&'static str, Option<&'static str>)> {
    vec![
        ("select 1::int4, 'héllo'::text, null::int8, now()::date is not null", None),
        ("select g::int4, md5(g::text), repeat('z', g % 50)::text from generate_series(1, 300) g", None),
        ("select 12 / (g - 4) from generate_series(1, 9) g", None),
        ("select $1::int4 + $2::int4, $3::text", Some("[5, 6, \"t\"]")),
        ("select * from no_such_relation_qa", None),
        ("select array[1,2,null,4]::int4[], '{\"a\":1}'::jsonb, 1.5::numeric, '2020-01-02 03:04:05'::timestamp", None),
        ("select repeat('q', 200000)", None),
        ("select 1 where false", None),
        ("select $1 as x", Some("[null]")),
    ]
}

#[test]
fn async_envelopes_do_not_depend_on_how_the_bytes_are_split() {
    let dsn = need_db!();
    let run = |plan: Plan| -> Vec<String> {
        let mut p = Pump::open(&dsn, plan);
        ffi_corpus().into_iter().map(|(sql, params)| p.run(sql, params)).collect()
    };
    let expected = run(Plan::Whole);
    assert!(expected.iter().any(|e| e.contains("\"error\"")));
    for plan in [
        Plan::Each(1),
        Plan::Each(5),
        Plan::Each(4096),
        Plan::Random { seed: 3, max: 7 },
        Plan::Random { seed: 77, max: 200 },
        Plan::Random { seed: 4242, max: 3000 },
    ] {
        assert_eq!(run(plan), expected, "plan {plan:?}");
    }
}

#[test]
fn async_and_blocking_modes_return_identical_envelopes() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let mut b = Blocking::connect(&dsn).unwrap();
    for (sql, params) in ffi_corpus() {
        let a = json_of(&p.run(sql, params));
        let c = b.query(sql, params);
        assert_eq!(a, c, "{sql}");
    }
}

#[test]
fn many_connections_interleave_independently() {
    let dsn = need_db!();
    let mut conns: Vec<Pump> = (0..4).map(|i| Pump::open(&dsn, Plan::Random { seed: i + 1, max: 100 })).collect();
    for round in 0..5 {
        for (i, p) in conns.iter_mut().enumerate() {
            p.submit(&format!("select {}::int4, pg_sleep(0.01)", i * 10 + round), None, false, false, false);
        }
        for (i, p) in conns.iter_mut().enumerate() {
            let v = json_of(&p.wait_result());
            assert_eq!(v["rows"][0][0], i * 10 + round);
        }
    }
    let _ = conn_config(&dsn);
}

// -- which statements the engine prepares (recording proxy) -------------------------------------------

use common::Proxy;

fn proxied(dsn: &str) -> (Proxy, Blocking) {
    let proxy = Proxy::start(dsn);
    let conn = Blocking::connect(&proxy.dsn(dsn)).unwrap();
    (proxy, conn)
}

/// `(column name, SQL type, array OID of that type, value of row i)` for every type the
/// `unnest` form supports.
#[allow(clippy::type_complexity)]
fn unnest_columns() -> Vec<(&'static str, &'static str, u32, Box<dyn Fn(usize) -> Value>)> {
    vec![
        ("c_i2", "int2", 1005, Box::new(|i| json!(i))),
        ("c_i4", "int4", 1007, Box::new(|i| json!(i * 1000))),
        ("c_i8", "int8", 1016, Box::new(|i| json!(i as i64 * 10_000_000_000))),
        ("c_f4", "float4", 1021, Box::new(|i| json!(i as f64 + 0.5))),
        ("c_f8", "float8", 1022, Box::new(|i| json!(i as f64 + 0.25))),
        ("c_num", "numeric", 1231, Box::new(|i| json!(format!("{i}.125")))),
        ("c_txt", "text", 1009, Box::new(|i| json!(format!("t{i}")))),
        ("c_vc", "varchar", 1015, Box::new(|i| json!(format!("v{i}")))),
        ("c_bp", "bpchar", 1014, Box::new(|i| json!(format!("b{i}")))),
        ("c_b", "bool", 1000, Box::new(|i| json!(i % 2 == 0))),
        ("c_ts", "timestamp", 1115, Box::new(|i| json!(format!("2024-01-0{}T10:20:30", i + 1)))),
        ("c_tz", "timestamptz", 1185, Box::new(|i| json!(format!("2024-01-0{}T10:20:30+00:00", i + 1)))),
        ("c_d", "date", 1182, Box::new(|i| json!(format!("2024-02-0{}", i + 1)))),
        ("c_t", "time", 1183, Box::new(|i| json!(format!("10:20:3{i}")))),
        ("c_u", "uuid", 2951, Box::new(|i| json!(format!("00000000-0000-0000-0000-00000000000{i}")))),
        ("c_j", "json", 199, Box::new(|i| json!(format!("{{\"a\": {i}}}")))),
        ("c_jb", "jsonb", 3807, Box::new(|i| json!(format!("{{\"a\": {i}}}")))),
        ("c_by", "bytea", 1001, Box::new(|i| json!(format!("de0{i}")))),
    ]
}

#[test]
fn executemany_binds_every_supported_type_as_one_array_in_one_fixed_statement() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    let cols = unnest_columns();
    let names: Vec<&str> = cols.iter().map(|c| c.0).collect();
    let ddl: Vec<String> = cols.iter().map(|c| format!("{} {}", c.0, c.1)).collect();
    for table in ["em_unnest", "em_rows"] {
        c.ok(&format!("create temp table {table} ({})", ddl.join(", ")), None);
    }
    let rows = 8;
    let placeholders: Vec<String> = (1..=cols.len()).map(|k| format!("${k}")).collect();
    let insert = |table: &str| format!("insert into {table} ({}) values ({})", names.join(", "), placeholders.join(", "));
    let columns: Vec<Vec<Value>> = cols.iter().map(|c| (0..rows).map(|i| (c.3)(i)).collect()).collect();

    let before = proxy.parses().len();
    let v = c.many(&insert("em_unnest"), &json!(columns).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(v["rows_affected"], rows);
    let parses = proxy.parses();
    let unnest_text = format!(
        "insert into em_unnest ({}) SELECT {} FROM unnest({}) AS u({})",
        names.join(", "),
        (1..=cols.len()).map(|k| format!("u.c{k}")).collect::<Vec<_>>().join(", "),
        placeholders.join(", "),
        (1..=cols.len()).map(|k| format!("c{k}")).collect::<Vec<_>>().join(", "),
    );
    let array_oids: Vec<u32> = cols.iter().map(|c| c.2).collect();
    assert_eq!(
        parses[before..],
        [(insert("em_unnest"), vec![]), (unnest_text.clone(), array_oids)],
        "one Parse for the single-row statement (types inferred), one typed Parse for the unnest form"
    );

    // A second call with the same text reuses both prepared statements.
    let again = proxy.count();
    let v = c.many(&insert("em_unnest"), &json!(columns).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(proxy.tags_since(again), "BES", "Bind/Execute/Sync only: no Parse, no Describe");
    assert_eq!(proxy.parses().len(), before + 2);

    // The same rows, one statement each, land identically.
    for i in 0..rows {
        let params: Vec<Value> = cols.iter().map(|c| (c.3)(i)).collect();
        c.ok(&insert("em_rows"), Some(&json!(params).to_string()));
    }
    let select = |table: &str| format!("select * from {table} order by c_i2");
    let unnest_rows = c.rows(&select("em_unnest"));
    assert_eq!(unnest_rows.as_array().unwrap().len(), 2 * rows);
    let single_rows = c.rows(&select("em_rows"));
    let doubled: Vec<Value> = single_rows.as_array().unwrap().iter().flat_map(|r| [r.clone(), r.clone()]).collect();
    assert_eq!(unnest_rows, Value::Array(doubled));

    // A DDL empties the statement cache: the next call prepares both statements again.
    c.ok("alter table em_unnest add column extra int4", None);
    let before = proxy.parses().len();
    let v = c.many(&insert("em_unnest"), &json!(columns).to_string());
    assert!(v.get("error").is_none(), "{v}");
    let parses = proxy.parses();
    assert_eq!(parses.len(), before + 2, "{parses:?}");
    assert_eq!(parses[before].0, insert("em_unnest"));
    assert_eq!(parses[before + 1].0, unnest_text);
}

#[test]
fn executemany_uses_the_array_form_from_eight_rows_and_sixty_four_columns() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    let table_columns: Vec<String> = (1..=65).map(|k| format!("a{k} int4")).collect();
    c.ok(&format!("create temp table wide ({})", table_columns.join(", ")), None);
    // A comment before VALUES makes each case its own statement text (the cache is keyed by text).
    let insert = |n: usize, case: usize| {
        let names: Vec<String> = (1..=n).map(|k| format!("a{k}")).collect();
        let marks: Vec<String> = (1..=n).map(|k| format!("${k}")).collect();
        format!("insert into wide /* case {case} */ ({}) values ({})", names.join(", "), marks.join(", "))
    };
    let payload = |n: usize, rows: usize| json!((0..n).map(|k| (0..rows).map(|r| r * 100 + k).collect::<Vec<_>>()).collect::<Vec<_>>()).to_string();
    let uses_unnest = |proxy: &Proxy, from: usize| proxy.parse_texts()[from..].iter().any(|t| t.contains("FROM unnest("));

    for (case, (n, rows, unnest)) in [(64, 8, true), (64, 7, false), (65, 8, false), (2, 8, true), (2, 9, true), (2, 3, false)].into_iter().enumerate() {
        let from = proxy.parses().len();
        let v = c.many(&insert(n, case), &payload(n, rows));
        assert!(v.get("error").is_none(), "n={n} rows={rows}: {v}");
        assert_eq!(v["rows_affected"], rows, "n={n} rows={rows}");
        assert_eq!(uses_unnest(&proxy, from), unnest, "n={n} rows={rows}: {:?}", &proxy.parse_texts()[from..]);
    }
    assert_eq!(c.rows("select count(*)::int4 from wide"), json!([[8 + 7 + 8 + 8 + 9 + 3]]));
}

#[test]
fn executemany_multi_row_statement_text_is_exact() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    c.ok("create temp table mr(a int4, b text, c int4)", None);
    let from = proxy.parses().len();
    // A `$` that is not a placeholder and a placeholder used twice.
    let v = c.many("INSERT INTO mr (a, b, c) Values ($1, 'x$', $2::int4 + $1)", "[[1,2,3],[10,20,30]]");
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(v["rows_affected"], 3);
    assert_eq!(
        proxy.parse_texts()[from..],
        ["INSERT INTO mr (a, b, c) Values ($1, 'x$', $2::int4 + $1),  ($3, 'x$', $4::int4 + $3),  ($5, 'x$', $6::int4 + $5)"].map(String::from)
    );
    assert_eq!(c.rows("select a, b, c from mr order by a"), json!([[1, "x$", 11], [2, "x$", 22], [3, "x$", 33]]));

    // Two-digit placeholders are renumbered as numbers.
    let names: Vec<String> = (1..=12).map(|k| format!("m{k}")).collect();
    c.ok(&format!("create temp table mr12 ({})", names.iter().map(|n| format!("{n} int4")).collect::<Vec<_>>().join(", ")), None);
    let marks = |base: usize| (1..=12).map(|k| format!("${}", base + k)).collect::<Vec<_>>().join(", ");
    let from = proxy.parses().len();
    let v = c.many(&format!("insert into mr12 values ({})", marks(0)), &json!((0..12).map(|k| vec![k, k + 100]).collect::<Vec<_>>()).to_string());
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(proxy.parse_texts()[from], format!("insert into mr12 values ({}),  ({})", marks(0), marks(12)));
    assert_eq!(c.rows("select * from mr12 order by m1"), json!([(0..12).collect::<Vec<_>>(), (100..112).collect::<Vec<_>>()]));
}

#[test]
fn executemany_text_ending_in_a_placeholder_is_handed_to_the_server_not_a_panic() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let v = c.many("select * from (values (1)) v(a) where a = $1", "[[1,2,3]]");
    assert_eq!(v["error"]["sqlstate"], "42601", "{v}");
    assert_eq!(c.rows("select 1::int4"), json!([[1]]));
}

#[test]
fn a_cached_statement_survives_until_a_ddl_clears_it() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    let select = "select $1::int4 as x";
    let before = proxy.parses().len();
    for _ in 0..3 {
        assert_eq!(c.rows_with(select, "[7]"), json!([[7]]));
    }
    assert_eq!(proxy.parses().len(), before + 1, "prepared once, then served from the cache");
    c.ok("create temp table cache_probe(a int4)", None);
    assert_eq!(c.rows_with(select, "[7]"), json!([[7]]));
    assert_eq!(proxy.parses().len(), before + 3, "the DDL itself and the re-prepared select");
    for ddl in ["drop table cache_probe", "set search_path to public", "reset search_path"] {
        let before = proxy.parses().len();
        c.ok(ddl, None);
        assert_eq!(c.rows_with(select, "[7]"), json!([[7]]), "after `{ddl}`");
        assert_eq!(proxy.parses().len(), before + 2, "`{ddl}` clears the cache");
    }
    // Statements that are not DDL leave it alone.
    let before = proxy.parses().len();
    c.ok("select 1", None);
    assert_eq!(c.rows_with(select, "[7]"), json!([[7]]));
    assert_eq!(proxy.parses().len(), before + 1);
}

/// Run an `executemany` of eight rows and report whether the `unnest` form prepared for it.
fn many_unnest(proxy: &Proxy, c: &mut Blocking, sql: &str, columns: Value) -> (Value, Vec<String>) {
    let from = proxy.parses().len();
    let v = c.many(sql, &columns.to_string());
    (v, proxy.parse_texts()[from..].to_vec())
}

fn eight(f: impl Fn(i64) -> i64) -> Value {
    json!((0..8).map(&f).collect::<Vec<_>>())
}

#[test]
fn executemany_rewrites_only_statements_the_array_form_can_reproduce() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    c.ok("create temp table ux(a int4, b int4 default 5)", None);
    let cols = || json!([eight(|i| i), eight(|i| i * 10)]);
    let rewritten = |texts: &[String]| texts.iter().any(|t| t.contains("FROM unnest("));

    // Rewritten: operators that merely look like comment openers, nested parentheses, a tail, quoted `$`/`(`/`--`.
    for (sql, b_of) in [
        ("insert into ux (a, b) values ($1 - 1, $2 * 2)", (|i: i64| i * 20) as fn(i64) -> i64),
        ("insert into ux (a, b) values ($1 / 1, coalesce($2, 0))", |i| i * 10),
        ("insert into ux (a, b) values ($1, $2 + length('--(/*$9'))", |i| i * 10 + 7),
        ("insert into ux (a, b) values ($1, $2)  on conflict do nothing", |i| i * 10),
        ("insert into ux (a, b) values ( $1 , $2 )", |i| i * 10),
    ] {
        c.ok("delete from ux", None);
        let (v, parses) = many_unnest(&proxy, &mut c, sql, cols());
        assert!(v.get("error").is_none(), "{sql}: {v}");
        assert_eq!(v["rows_affected"], 8, "{sql}");
        assert!(rewritten(&parses), "{sql}: {parses:?}");
        let expected: Vec<Value> = (0..8).map(|i| json!([if sql.contains("- 1") { i - 1 } else { i }, b_of(i)])).collect();
        assert_eq!(c.rows("select a, b from ux order by a"), Value::Array(expected), "{sql}");
    }
    let (_, parses) = many_unnest(&proxy, &mut c, "insert into ux (a, b) values ($1, $2)  on conflict do nothing", cols());
    assert!(parses.is_empty(), "cached: {parses:?}");
    c.ok("delete from ux", None);
    let (_, parses) = many_unnest(&proxy, &mut c, "insert into ux (b, a) values ($1, $2)  on conflict (a) do nothing", cols());
    assert_eq!(
        parses[1],
        "insert into ux (b, a) SELECT u.c1, u.c2 FROM unnest($1, $2) AS u(c1, c2) WHERE true  on conflict (a) do nothing"
    );

    // Left to the multi-row statement (still correct): DEFAULT, comments, `$` outside the row,
    // a row of several tuples, no parenthesised row, VALUES inside an identifier.
    c.ok("create or replace function qa_myvalues(i int) returns int language sql as 'select i'", None);
    c.ok("create or replace function qa_values(i int) returns int language sql as 'select i'", None);
    for sql in [
        "insert into ux (a, b) values ($1, default)",
        "insert into ux (a, b) values ($1, DeFaUlT)",
        "insert into ux (a, b) values ($1, $2 /* c */)",
        "insert into ux (a, b) values ($1, $2 -- c\n)",
        "insert into ux (a, b) values ($1, $2) returning $1",
        "insert into ux (a, b) values ($1, $2), (1, 2)",
        "insert into ux (a, b) values ($1, $2) on conflict (a) do update set b = $1",
        "insert into ux (a, b) select $1, $2 from (values (1)) v",
        "insert into ux (a, b) select qa_myvalues($1), qa_myvalues($2)",
        "insert into ux (a, b) select qa_values($1), qa_values($2)",
    ] {
        c.ok("delete from ux", None);
        let (v, parses) = many_unnest(&proxy, &mut c, sql, cols());
        assert!(!rewritten(&parses), "{sql}: {parses:?}");
        if ["returning", "(1, 2)", "select", "update set"].iter().any(|w| sql.contains(w)) {
            continue; // not valid as a multi-row statement either; only the choice of form matters
        }
        assert!(v.get("error").is_none(), "{sql}: {v}");
        assert_eq!(v["rows_affected"], 8, "{sql}");
    }

    // VALUES as the very first word: there is no byte in front of it to look at.
    let (v, _) = many_unnest(&proxy, &mut c, "values ($1, $2)", cols());
    assert_eq!(v["rows"], json!((0..8).map(|i| json!([i, i * 10])).collect::<Vec<_>>()));
}

// -- parameter typing fallbacks ------------------------------------------------------------------------

#[test]
fn a_parameter_the_server_cannot_type_is_retried_as_text_after_a_rollback() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    let skip = proxy.count();
    // `pg_typeof($1)` gives the server nothing to infer from (42P18); no null among the values.
    let sql = "select pg_typeof($1)::text as x";
    assert_eq!(c.rows_with(sql, "[5]"), json!([["text"]]));
    assert_eq!(proxy.tags_since(skip), "PDSQPDSBES");
    assert_eq!(proxy.parses(), [(sql.to_string(), vec![]), (sql.to_string(), vec![25])]);
}

/// The `Q` messages of the client's stream after the first `skip`, as their SQL.
fn simple_queries(proxy: &Proxy, skip: usize) -> Vec<String> {
    proxy.frontend()[skip..]
        .iter()
        .filter(|(tag, _)| *tag == b'Q')
        .map(|(_, body)| String::from_utf8(body[..body.len() - 1].to_vec()).unwrap())
        .collect()
}

fn txn_status(c: &Blocking) -> u8 {
    unsafe { ffi_conn_txn_status(c.0) as u8 }
}

// The block's "write" in these tests is a transaction-local setting: `set_config(.., true)` is
// undone by ROLLBACK (or ROLLBACK TO SAVEPOINT) and gone outside a block, and needs no DDL (a
// CREATE bumps the cache epoch every other test's connection sees).
const SET_A: &str = "select set_config('qa.blk', '1', true)";
const GET_A: &str = "select coalesce(nullif(current_setting('qa.blk', true), ''), 'none')";

#[test]
fn txn_block_a_parameter_the_server_cannot_type_keeps_the_blocks_writes() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    assert_eq!(txn_status(&c), b'I');
    c.ok("begin", None);
    assert_eq!(txn_status(&c), b'T');
    c.ok(SET_A, None);
    let skip = proxy.count();
    let sql = "select pg_typeof($1)::text as x"; // 42P18 until the types are declared
    assert_eq!(c.rows_with(sql, "[5]"), json!([["text"]]));
    assert_eq!(txn_status(&c), b'T', "the block is still open");
    // (a Close batch in front is another connection's DDL emptying this one's cache)
    assert_eq!(proxy.tags_since(skip).trim_start_matches("CS"), "QPDSQPDSQBES");
    assert_eq!(
        simple_queries(&proxy, skip),
        ["SAVEPOINT pgflowrs_fit", "ROLLBACK TO SAVEPOINT pgflowrs_fit", "RELEASE SAVEPOINT pgflowrs_fit"]
    );
    assert_eq!(c.rows(GET_A), json!([["1"]]), "the write made before the statement is gone");
    // a NULL the server cannot type recovers the same way
    assert_eq!(c.rows_with("select $1 is null", "[null]"), json!([[true]]));
    // the second run of a recovered statement does not hit the cache (it is not cacheable) and recovers again
    assert_eq!(c.rows_with(sql, "[6]"), json!([["text"]]));
    assert_eq!(c.rows(GET_A), json!([["1"]]));
    c.ok("commit", None);
    assert_eq!(txn_status(&c), b'I');
}

#[test]
fn txn_block_a_failed_statement_leaves_it_aborted_until_rollback_to_the_callers_savepoint() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    c.ok("begin", None);
    c.ok(SET_A, None);
    c.ok("savepoint sp", None);
    c.ok("select set_config('qa.blk2', '2', true)", None);
    let skip = proxy.count();
    let v = c.query("select * from qa_no_such_table where a = $1", Some("[null]"));
    assert_eq!(v["error"]["sqlstate"], "42P01", "{v}");
    assert_eq!(txn_status(&c), b'E', "aborted, as PostgreSQL has it");
    assert!(!simple_queries(&proxy, skip).iter().any(|q| q == "ROLLBACK"), "{:?}", simple_queries(&proxy, skip));
    assert_eq!(c.query("select 1::int4", None)["error"]["sqlstate"], "25P02");
    c.ok("rollback to savepoint sp", None);
    assert_eq!(txn_status(&c), b'T');
    assert_eq!(c.rows(GET_A), json!([["1"]]), "the write before the savepoint stays");
    assert_eq!(
        c.rows("select coalesce(nullif(current_setting('qa.blk2', true), ''), 'none')"),
        json!([["none"]]),
        "the write after it is undone"
    );
    c.ok("commit", None);
}

#[test]
fn txn_block_the_first_statement_needing_the_recovery_stays_in_the_block_its_begin_opened() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.submit("select pg_typeof($1)::text as x", Some("[5]"), true, false, false);
    assert_eq!(json_of(&p.wait_result())["rows"], json!([["text"]]));
    assert_eq!(unsafe { ffi_conn_txn_status(p.h) }, 84, "the BEGIN of the flight is still in force");
    p.run(SET_A, None);
    assert_eq!(p.run_json(GET_A, None)["rows"], json!([["1"]]), "the statement after it ran outside the block");
    p.run("rollback", None);
    assert_eq!(p.run_json(GET_A, None)["rows"], json!([["none"]]));
}

#[test]
fn only_inference_failures_or_nulls_trigger_the_retries() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);

    // A syntax error without nulls surfaces after one Parse: no rollback, no retry.
    let skip = proxy.count();
    let v = c.query("selec 1", None);
    assert_eq!(v["error"]["sqlstate"], "42601", "{v}");
    assert_eq!(proxy.tags_since(skip), "PDS");

    // With a null among the values any prepare failure is retried (text, then the values' types)
    // and the first error is what the caller sees.
    let skip = proxy.count();
    let v = c.query("select * from qa_no_such_table where a = $1", Some("[null]"));
    assert_eq!(v["error"]["sqlstate"], "42P01", "{v}");
    assert_eq!(v["error"]["message"], "db error: ERROR: relation \"qa_no_such_table\" does not exist");
    assert_eq!(proxy.tags_since(skip), "PDSQPDSQPDS");
    let sql = "select * from qa_no_such_table where a = $1".to_string();
    assert_eq!(proxy.parses()[1..].to_vec(), [(sql.clone(), vec![]), (sql.clone(), vec![25]), (sql, vec![25])]);
    assert_eq!(c.rows("select 1::int4"), json!([[1]]), "the connection is usable afterwards");
}

#[test]
fn values_declare_their_own_types_when_neither_inference_nor_text_works() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    // `pg_typeof($n)` cannot be inferred (42P18) and `$n + 1` does not exist for text, so only
    // the types implied by the values work.
    let uuid = "123e4567-e89b-12d3-a456-426614174000";
    let params = json!([
        uuid,                        // uuid
        "2024-01-02",                // date: ten characters
        "2024-01-02T03:04:05+00:00", // timestamptz
        "2024-01-02T03:04:05",       // no offset: still read as timestamptz (it is tried first)
        "2024-01-02 not a time",     // dashes in place but no timestamp
        "2024-0a-02 xxxxx",          // second dash missing
        "abcd-ef-ghijk",             // first dash only at index 4: second at 7? no: index 7 is 'g'
        "abc1234-123456",            // dash at 7 but not at 4
        "ab",                        // shorter than any date
        "2024-1-2",                  // dashes at 4 and 6
        true,
        5,
        2.5,
    ]);
    let n = 13;
    let typeofs: Vec<String> = (1..=10).map(|k| format!("pg_typeof(${k})::text")).collect();
    let sql = format!("select {}, pg_typeof($11)::text, $12 + 1, $13 + 1", typeofs.join(", "));
    let skip = proxy.count();
    let v = c.ok(&sql, Some(&params.to_string()));
    assert_eq!(
        v["rows"],
        json!([["uuid", "date", "timestamp with time zone", "timestamp with time zone", "text", "text", "text", "text", "text", "text", "boolean", 6, 3.5]])
    );
    assert_eq!(proxy.tags_since(skip), "PDSQPDSQPDSBES");
    let parses = proxy.parses();
    let oids = &parses.last().unwrap().1;
    assert_eq!(parses.last().unwrap().0, sql);
    assert_eq!(oids, &vec![2950, 1082, 1184, 1184, 25, 25, 25, 25, 25, 25, 16, 20, 701]);
    assert_eq!(oids.len(), n);
}

#[test]
fn a_number_or_bool_meeting_a_text_placeholder_is_prepared_again_with_its_own_type() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    let first = proxy.parses().len();

    assert_eq!(c.rows_with("select $1::text as a", "[5]"), json!([["5"]]));
    assert_eq!(c.rows_with("select $1::text || '' as b", "[true]"), json!([["true"]]));
    assert_eq!(c.rows_with("select $1::text || '!' as c", "[2.5]"), json!([["2.5!"]]));
    // A text value keeps the text placeholder; no second Parse.
    assert_eq!(c.rows_with("select $1::text || '?' as d", r#"["s"]"#), json!([["s?"]]));
    let parses = proxy.parses()[first..].to_vec();
    assert_eq!(
        parses,
        [
            ("select $1::text as a".to_string(), vec![]),
            ("select $1::text as a".to_string(), vec![20]),
            ("select $1::text || '' as b".to_string(), vec![]),
            ("select $1::text || '' as b".to_string(), vec![16]),
            ("select $1::text || '!' as c".to_string(), vec![]),
            ("select $1::text || '!' as c".to_string(), vec![701]),
            ("select $1::text || '?' as d".to_string(), vec![]),
        ]
    );

    // Only the text placeholders are replaced: the int4 one keeps its inferred type.
    let first = proxy.parses().len();
    assert_eq!(c.rows_with("select $1::text as a, $2::int4 as b, $3::text as c", r#"[5, 6, "x"]"#), json!([["5", 6, "x"]]));
    assert_eq!(proxy.parses()[first + 1].1, vec![20, 23, 25]);

    // A null among the values leaves the inferred text placeholders alone.
    let first = proxy.parses().len();
    assert_eq!(c.rows_with("select $1::text as n1, $2::text as n2", "[null, 5]"), json!([[null, "5"]]));
    assert_eq!(proxy.parses().len(), first + 1);
}

#[test]
fn transaction_control_with_a_trailing_semicolon_goes_through_the_simple_protocol() {
    let dsn = need_db!();
    let (proxy, mut c) = proxied(&dsn);
    c.ok("create temp table txsemi(a int4)", None);
    for (open, close) in [("begin;", "rollback;"), ("BEGIN ;", "commit;"), ("start transaction", "end")] {
        let skip = proxy.count();
        c.ok(open, None);
        c.ok("insert into txsemi values (1)", None);
        c.ok(close, None);
        let tags = proxy.tags_since(skip);
        assert!(tags.starts_with('Q') && tags.ends_with('Q'), "{open}/{close}: {tags}");
    }
    assert_eq!(c.rows("select count(*)::int4 from txsemi"), json!([[2]]), "rolled back, committed, committed");
}

#[test]
fn an_empty_statement_affects_no_rows() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    for sql in ["", " ", ";", "-- nothing"] {
        let v = c.ok(sql, None);
        assert_eq!(v["rows_affected"], 0, "{sql:?}: {v}");
        assert_eq!(v["rows"], json!([]), "{sql:?}");
    }
}

// -- exact renderings ------------------------------------------------------------------------------------

fn raw_cells(envelope: &str) -> &str {
    let from = envelope.find("\"rows\":[[").expect("a row") + "\"rows\":[[".len();
    &envelope[from..envelope.find("]],\"rows_affected\"").expect("the end of the rows")]
}

#[test]
fn json_and_temporal_cells_are_rendered_byte_for_byte() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    // Blanks outside strings go, blanks inside strings stay; numbers of 16 or more digits or with an
    // exponent are re-serialised the way a float round trip would write them.
    for (sql, cells) in [
        (
            "select '{\"a b\": \"x  y\", \"n\": [1, 2.5, 123456789012345], \"t\": true, \"z\": null, \"d1\": 1.50}'::jsonb",
            r#"{"n":[1,2.5,123456789012345],"t":true,"z":null,"d1":1.50,"a b":"x  y"}"#,
        ),
        (
            r#"select '[1234567890123456, 12345678901234567890.5, 1e100, 1E-5, -0.5, "1e5 ", "q\" r"]'::jsonb"#,
            r#"[1234567890123456,1.2345678901234567e+19,1e+100,0.00001,-0.5,"1e5 ","q\" r"]"#,
        ),
        ("select '[1 , 2]'::jsonb, '[ ]'::jsonb, '{}'::jsonb, '\"x\"'::jsonb", r#"[1,2],[],{},"x""#),
        ("select '[[1, [2]], {\"k\": [3]}]'::jsonb", r#"[[1,[2]],{"k":[3]}]"#),
        // PostgreSQL prints jsonb numbers without an exponent: 1e100 is 101 digits (re-serialised), 1E-5 stays plain.
        ("select '[1e100]'::jsonb, '[1E-5]'::jsonb, '[2e3, 1.5e2]'::jsonb, '{\"x\": 3e0}'::jsonb", r#"[1e+100],[0.00001],[2000,150],{"x":3}"#),
        // Strings made only of the characters that need escaping.
        (r#"select '"', '""', '\', '\\', '"\'"#, r#""\"","\"\"","\\","\\\\","\"\\""#),
        (
            "select '0999-12-31 01:02:03.000456'::timestamp, '2024-02-29 23:59:59.1'::timestamp, '0001-01-01'::date, \
             '0010-10-10'::date, '1000-01-01'::date, '9999-12-31'::date",
            r#""0999-12-31T01:02:03.000456","2024-02-29T23:59:59.100000","0001-01-01","0010-10-10","1000-01-01","9999-12-31""#,
        ),
        (
            "select '01:02:03.000009'::time, '23:59:59.999999'::time, '00:00:00'::time, '10:20:30.5'::time",
            r#""01:02:03.000009","23:59:59.999999","00:00:00","10:20:30.500000""#,
        ),
        (
            "select '2024-02-29 23:59:59.1+00'::timestamptz, '0999-12-31 01:02:03.000456+00'::timestamptz, \
             '2020-01-02 03:04:05+05:30'::timestamptz, '2020-01-02 03:04:05-03:30'::timestamptz, '9999-12-31 23:59:59.999999+00'::timestamptz",
            r#""2024-02-29T23:59:59.100000Z","0999-12-31T01:02:03.000456Z","2020-01-01T21:34:05Z","2020-01-02T06:34:05Z","9999-12-31T23:59:59.999999Z""#,
        ),
        // Outside what Python's datetime holds (and infinities) come back as null; BC years print as year 0.
        (
            "select 'infinity'::date, '-infinity'::date, '10000-01-01'::date, 'infinity'::timestamp, '-infinity'::timestamp, \
             '10000-01-01 00:00:00'::timestamp, 'infinity'::timestamptz, '10000-01-01 00:00:00+00'::timestamptz",
            "null,null,null,null,null,null,null,null",
        ),
        (
            "select '0001-01-01 BC'::date, '0001-01-01 00:00:00 BC'::timestamp, '0001-01-01 BC 00:00:00+00'::timestamptz",
            r#""0000-01-01","0000-01-01T00:00:00","0000-01-01T00:00:00Z""#,
        ),
        // OID is unsigned 32-bit.
        ("select 1259::oid, null::oid, '4294967295'::oid", "1259,null,4294967295"),
        // Text needing escapes and text that does not.
        (
            "select 'plain', 'q\"uote', 'back\\slash', 'tab\there', 'é€😀', chr(1), ''::text, 'x'::name, 'y'::\"char\"",
            r#""plain","q\"uote","back\\slash","tab\there","é€😀","\u0001","","x","y""#,
        ),
    ] {
        let envelope = c.raw(sql);
        assert_eq!(raw_cells(&envelope), cells, "{sql}");
    }
}

#[test]
fn numeric_cells_match_the_servers_own_text_form() {
    let dsn = need_db!();
    let mut c = Blocking::connect(&dsn).unwrap();
    let literals = [
        "0", "0.0", "0.000", "1", "-1", "9999", "10000", "10001", "99999999", "100000000", "0.1", "0.0001", "0.00001",
        "0.000123456789", "-0.000000001", "123456789.123456789", "9999.9999", "10000.0001", "99999999999999999999999999.99",
        "100000000000000000000.000000000000000000001", "1e20", "1.5e-10", "1e-30", "-12345.678", "12345678901234567890.123456789",
        "0.5", "1.10", "1.1000", "1.10000", "1000.1", "1000000.000001", "-0.5", "'NaN'", "'Infinity'", "'-Infinity'",
    ];
    let select: Vec<String> = literals.iter().map(|l| format!("{l}::numeric, ({l}::numeric)::text")).collect();
    let v = c.ok(&format!("select {}", select.join(", ")), None);
    let row = v["rows"][0].as_array().unwrap();
    for (i, l) in literals.iter().enumerate() {
        assert_eq!(row[2 * i], row[2 * i + 1], "{l}");
    }
    // Scaled values keep their trailing zeros, and a numeric column of many rows agrees with the cast.
    let v = c.ok("select n, n::text from (select (g * 7919)::numeric / (10000::numeric ^ (g % 5)::numeric) as n from generate_series(-300, 300) g) t", None);
    for r in v["rows"].as_array().unwrap() {
        assert_eq!(r[0], r[1]);
    }
}

// -- pipelines (`ffi_conn_submit_pipeline`) ---------------------------------------------------------

impl Pump {
    fn submit_pipeline(&mut self, statements: &Value, begin: bool) -> i32 {
        let payload = c(&statements.to_string());
        self.status = unsafe { ffi_conn_submit_pipeline(self.h, payload.as_ptr() as *const u8, begin as i32) };
        self.flush();
        self.status
    }

    fn pipeline(&mut self, statements: &Value) -> Value {
        self.submit_pipeline(statements, false);
        json_of(&self.wait_result())
    }
}

fn aborted() -> Value {
    json!({"error": {"message": "pipeline aborted: an earlier statement of the pipeline failed", "sqlstate": "", "aborted": true}})
}

#[test]
fn async_pipeline_returns_each_statements_envelope_in_order() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table pf_a(a int4, b text)", None);
    let v = p.pipeline(&json!([
        ["insert into pf_a values ($1, $2)", [1, "x"]],
        ["insert into pf_a values ($1, $2)", [2, null]],
        ["select a, b from pf_a order by a", null],
        ["select $1::int8 + 1 as n", [41]],
        ["update pf_a set b = 'u' where a > 0", []],
    ]));
    assert!(v.get("sync_error").is_none(), "{v}");
    let r = &v["results"];
    assert_eq!(r[0], json!({"columns": [], "rows": [], "rows_affected": 1}));
    assert_eq!(r[1], json!({"columns": [], "rows": [], "rows_affected": 1}));
    assert_eq!(r[2], json!({"columns": [{"name":"a","oid":23},{"name":"b","oid":25}], "rows": [[1,"x"],[2,null]], "rows_affected": 2}));
    assert_eq!(r[3], json!({"columns": [{"name":"n","oid":20}], "rows": [[42]], "rows_affected": 1}));
    assert_eq!(r[4]["rows_affected"], 2);
    assert_eq!(r.as_array().unwrap().len(), 5);
    assert_eq!(p.run_json("select count(*)::int4 from pf_a", None)["rows"], json!([[2]]));
}

#[test]
fn async_pipeline_results_equal_the_single_statement_results() {
    let dsn = need_db!();
    let mut single = Blocking::connect(&dsn).unwrap();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let ddl = "create temp table pe(i int4, t text, n numeric, d date, j jsonb, u uuid)";
    single.ok(ddl, None);
    p.run(ddl, None);
    let statements = json!([
        ["insert into pe values ($1, $2, $3, $4, $5, $6)", [1, "a", "1.50", "2024-03-04", "{\"k\": [1, 2]}", "00000000-0000-0000-0000-000000000001"]],
        ["insert into pe values ($1, $2, $3, $4, $5, $6)", [2, null, null, null, null, null]],
        ["select * from pe order by i", null],
        ["select $1", [null]],
        ["select $1::text", [7]],
        ["select $1::text as s, $2::bool as b", ["x", true]],
        ["select g, g::text, g * 1.5 from generate_series(1, 30) g", null],
        ["select * from pe where i = $1", [99]],
        ["select 1::int2, 'é'::text, 1e300::float8, '{1,2}'::int4[], 'a=>1'::text", null]
    ]);
    let piped = p.pipeline(&statements);
    for (i, item) in statements.as_array().unwrap().iter().enumerate() {
        let sql = item[0].as_str().unwrap();
        let params = item[1].as_array().map(|a| Value::Array(a.clone()).to_string());
        let alone = single.query(sql, params.as_deref());
        assert_eq!(piped["results"][i], alone, "statement {i}: {sql}");
    }
}

#[test]
fn async_pipeline_prepares_each_distinct_statement_once_and_runs_in_one_flight() {
    let dsn = need_db!();
    let proxy = Proxy::start(&dsn);
    let mut p = Pump::open(&proxy.dsn(&dsn), Plan::Whole);
    let skip = proxy.count();
    let kid = "select $1::int4 + 1";
    let other = "select $1::text";
    let statements: Vec<Value> = (0..12)
        .map(|i| if i % 3 == 0 { json!([other, ["t"]]) } else { json!([kid, [i]]) })
        .collect();
    let v = p.pipeline(&json!(statements));
    assert_eq!(v["results"][1]["rows"], json!([[2]]));
    assert_eq!(v["results"][3]["rows"], json!([["t"]]));
    // Two distinct statements: both prepared together (PDS PDS), then the 12 executions and ONE sync.
    assert_eq!(proxy.tags_since(skip), format!("PDSPDS{}S", "BE".repeat(12)));
    assert_eq!(proxy.parse_texts().iter().filter(|t| *t == kid).count(), 1);
    // The second time nothing is prepared: only the executions and the sync.
    let skip = proxy.count();
    let v = p.pipeline(&json!(statements));
    assert_eq!(v["results"][2]["rows"], json!([[3]]));
    assert_eq!(proxy.tags_since(skip), format!("{}S", "BE".repeat(12)));
    // The cache is the single-statement path's too.
    let skip = proxy.count();
    assert_eq!(p.run_json(kid, Some("[5]"))["rows"], json!([[6]]));
    assert_eq!(proxy.tags_since(skip), "BES");
}

#[test]
fn async_pipeline_server_error_in_the_middle_is_reported_in_place() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table pm(i int primary key)", None);
    let v = p.pipeline(&json!([
        ["insert into pm values ($1)", [1]],
        ["insert into pm values ($1)", [1]],
        ["insert into pm values ($1)", [2]],
        ["select 1", null],
    ]));
    assert_eq!(v["results"][0]["rows_affected"], 1);
    assert_eq!(v["results"][1]["error"]["sqlstate"], "23505");
    assert!(v["results"][1]["error"]["message"].as_str().unwrap().contains("duplicate key"));
    assert_eq!(v["results"][2], aborted());
    assert_eq!(v["results"][3], aborted());
    assert!(v.get("sync_error").is_none());
    // The single Sync rolled the implicit transaction back; the connection is in sync.
    assert_eq!(p.run_json("select count(*)::int4 from pm", None)["rows"], json!([[0]]));
    assert_eq!(p.pipeline(&json!([["select 2::int4", null]]))["results"][0]["rows"], json!([[2]]));
}

#[test]
fn async_pipeline_statement_the_server_cannot_parse_fails_it_before_anything_runs() {
    let dsn = need_db!();
    let proxy = Proxy::start(&dsn);
    let mut p = Pump::open(&proxy.dsn(&dsn), Plan::Whole);
    p.run("create temp table pp(i int)", None);
    let v = p.pipeline(&json!([
        ["insert into pp values ($1)", [1]],
        ["selec nonsense", null],
        ["insert into pp values ($1)", [2]],
    ]));
    assert_eq!(v["results"][0], aborted());
    assert_eq!(v["results"][1]["error"]["sqlstate"], "42601");
    assert_eq!(v["results"][2], aborted());
    assert_eq!(p.run_json("select count(*)::int4 from pp", None)["rows"], json!([[0]]));
    // Inside a transaction a failed Parse aborts it, as it would anywhere.
    p.submit("select 1", None, true, false, false);
    p.wait_result();
    let v = p.pipeline(&json!([["selec nonsense", null]]));
    assert_eq!(v["results"][0]["error"]["sqlstate"], "42601");
    assert_eq!(p.run_json("select 1", None)["error"]["sqlstate"], "25P02");
    p.run("rollback", None);
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
}

#[test]
fn async_pipeline_refuses_transaction_control_and_ddl_without_sending_anything() {
    let dsn = need_db!();
    let proxy = Proxy::start(&dsn);
    let mut p = Pump::open(&proxy.dsn(&dsn), Plan::Whole);
    let skip = proxy.count();
    for sql in ["begin", "COMMIT", "  -- c\nrollback;", "savepoint s", "create table pq_never(i int)", "drop table pq_never", "alter table x add column y int", "truncate x", "set search_path = public", "reset all"] {
        let v = p.pipeline(&json!([["select 1", null], [sql, null]]));
        assert_eq!(v["error"]["sqlstate"], "0A000", "{sql}: {v}");
        assert!(v["error"]["message"].as_str().unwrap().starts_with("statement 1:"), "{v}");
    }
    assert_eq!(proxy.count(), skip, "nothing went on the wire");
    assert_eq!(p.run_json("select 1::int4", None)["rows"], json!([[1]]));
}

#[test]
fn async_pipeline_begin_flag_joins_the_pipeline_to_a_new_transaction() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table pb(i int)", None);
    p.submit_pipeline(&json!([["insert into pb values (1)", null], ["insert into pb values (2)", null]]), true);
    let v = json_of(&p.wait_result());
    assert!(v.get("error").is_none() && v["results"][1]["rows_affected"] == 1, "{v}");
    p.run("rollback", None);
    assert_eq!(p.run_json("select count(*)::int4 from pb", None)["rows"], json!([[0]]), "begin opened a transaction the rollback undid");
    // Without begin the implicit transaction commits.
    p.pipeline(&json!([["insert into pb values (1)", null]]));
    p.run("rollback", None);
    assert_eq!(p.run_json("select count(*)::int4 from pb", None)["rows"], json!([[1]]));
}

#[test]
fn async_pipeline_bad_payloads_become_envelopes() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    for payload in ["not json", "{}", "[[1, []]]", "[[\"select 1\", 5]]"] {
        let payload_c = c(payload);
        let status = unsafe { ffi_conn_submit_pipeline(p.h, payload_c.as_ptr() as *const u8, 0) };
        assert_ne!(status & ST_RESULT, 0, "{payload}");
        let v = json_of(&p.take_result().unwrap());
        assert!(v["error"]["message"].as_str().unwrap().starts_with("pipeline json:"), "{payload}: {v}");
    }
    let bad = CString::new(vec![0xffu8, 0xfe]).unwrap();
    let status = unsafe { ffi_conn_submit_pipeline(p.h, bad.as_ptr() as *const u8, 0) };
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"pipeline is not valid UTF-8"}}"#);
    // An empty pipeline is an empty result.
    assert_eq!(p.pipeline(&json!([])), json!({"results": []}));
    // One pipeline at a time.
    p.submit_pipeline(&json!([["select pg_sleep(0.1)", null]]), false);
    let status = p.submit_pipeline(&json!([["select 1", null]]), false);
    assert_ne!(status & ST_RESULT, 0);
    assert_eq!(p.take_result().unwrap(), r#"{"error":{"message":"a statement is already in flight"}}"#);
    let first = json_of(&p.wait_result());
    assert_eq!(first["results"][0]["rows_affected"], 1);
}

#[test]
fn async_pipeline_deferred_commit_failure_is_a_sync_error() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    p.run("create temp table pd(i int, constraint pd_u unique (i) deferrable initially deferred)", None);
    let v = p.pipeline(&json!([["insert into pd values (1)", null], ["insert into pd values (1)", null]]));
    assert_eq!(v["results"][0]["rows_affected"], 1);
    assert_eq!(v["results"][1]["rows_affected"], 1);
    assert_eq!(v["sync_error"]["sqlstate"], "23505", "{v}");
    assert_eq!(p.run_json("select count(*)::int4 from pd", None)["rows"], json!([[0]]));
}

#[test]
fn async_pipeline_envelope_is_the_same_however_the_replies_are_split() {
    let dsn = need_db!();
    let statements = json!([
        ["select g, md5(g::text) from generate_series(1, 200) g", null],
        ["select $1::int4", [5]],
        ["select 1/0", null],
        ["select 2", null],
    ]);
    let whole = Pump::open(&dsn, Plan::Whole).pipeline(&statements);
    assert_eq!(whole["results"][2]["error"]["sqlstate"], "22012");
    for plan in [Plan::Each(1), Plan::Random { seed: 3, max: 13 }, Plan::Random { seed: 4, max: 700 }] {
        assert_eq!(Pump::open(&dsn, plan).pipeline(&statements), whole, "{plan:?}");
    }
}

#[test]
fn async_pipeline_eof_mid_flight_fails_every_unanswered_statement() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    // Prepared already: the pipeline goes out as executions, and EOF arrives while they run.
    let statements = |sleep: u32| json!([["select pg_sleep($1)", [sleep]], ["select 2", null]]);
    p.pipeline(&statements(0));
    let status = p.submit_pipeline(&statements(5), false);
    assert_eq!(status & ST_RESULT, 0);
    let status = unsafe { ffi_conn_eof(p.h) };
    assert_ne!(status & ST_RESULT, 0);
    assert_ne!(status & ST_FAILED, 0);
    let v = json_of(&p.take_result().unwrap());
    let closed = json!({"error": {"message": "connection closed", "sqlstate": ""}});
    assert_eq!(v["results"], json!([closed, closed]));
    assert_eq!(v["sync_error"], closed["error"]);
    // And a pipeline submitted after that fails at once, the same way.
    let status = p.submit_pipeline(&json!([["select 1", null]]), false);
    assert_ne!(status & ST_RESULT, 0);
    let v = json_of(&p.take_result().unwrap());
    assert_eq!(v["results"][0]["error"]["message"], "connection closed");
}

#[test]
fn async_pipeline_eof_while_preparing_reports_the_statement_and_skips_the_rest() {
    let dsn = need_db!();
    let mut p = Pump::open(&dsn, Plan::Whole);
    let status = p.submit_pipeline(&json!([["select pg_sleep(5)", null], ["select 2", null]]), false);
    assert_eq!(status & ST_RESULT, 0);
    let status = unsafe { ffi_conn_eof(p.h) };
    assert_ne!(status & ST_RESULT, 0);
    let v = json_of(&p.take_result().unwrap());
    assert_eq!(v["results"][0]["error"]["message"], "connection closed");
    assert_eq!(v["results"][1], aborted());
}
