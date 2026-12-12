//! Builds the fuzzers' seed corpus from real server transcripts. Not a test of
//! behaviour: run explicitly with
//!   PGFLOWRS_TEST_DSN=... cargo test --test fuzz_seeds -- --ignored
//! It writes `fuzz/corpus/{core_feed,ffi_feed}/seed-*` (or `$FUZZ_SEED_DIR/...`).
mod common;

#[path = "../fuzz/src/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::ffi::{CStr, CString};
use std::io::{Read, Write};
use std::net::TcpStream;

use common::backend as be;
use common::{Conn, Plan, RawBytes};
use sqlahydrate::sio::ToSql;
use sqlahydrate::*;

fn out_dir(target: &str) -> std::path::PathBuf {
    let root = std::env::var("FUZZ_SEED_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/corpus"));
    let dir = root.join(target);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Seeds {
    dir: std::path::PathBuf,
    n: usize,
}

impl Seeds {
    fn new(target: &str) -> Seeds {
        Seeds { dir: out_dir(target), n: 0 }
    }

    fn add(&mut self, mode: u8, chunk: u8, body: &[u8]) {
        let mut data = vec![mode, chunk];
        data.extend_from_slice(body);
        std::fs::write(self.dir.join(format!("seed-{:03}-m{mode:02x}-c{chunk}", self.n)), data).unwrap();
        self.n += 1;
    }
}

fn delta(conn: &mut Conn, f: impl FnOnce(&mut Conn)) -> Vec<u8> {
    let before = conn.recv.len();
    f(conn);
    conn.recv[before..].to_vec()
}

fn raw(v: &RawBytes) -> &(dyn ToSql + Sync) {
    v
}

#[test]
#[ignore]
fn write_core_feed_seeds() {
    let dsn = need_db!();
    let mut seeds = Seeds::new("core_feed");
    // Startup: the real SCRAM conversation, a trust greeting, scripted cleartext / md5 / failures.
    let c = Conn::connect(&dsn, Plan::Whole).unwrap();
    for chunk in [0u8, 1, 9] {
        seeds.add(0, chunk, &c.recv);
    }
    seeds.add(1, 0, &be::greeting());
    let mut v = be::auth_cleartext();
    v.extend(be::greeting());
    seeds.add(0, 0, &v);
    let mut v = be::auth_md5([1, 2, 3, 4]);
    v.extend(be::greeting());
    seeds.add(0, 3, &v);
    seeds.add(0, 0, &be::error("FATAL", "28P01", "password authentication failed", None, None));
    seeds.add(1, 0, &be::auth_sasl(&["SCRAM-SHA-256"]));
    drop(c);

    let mut conn = Conn::connect(&dsn, Plan::Whole).unwrap();
    conn.exec("create type pg_temp.mood as enum ('sad','happy')").unwrap();
    let mut capture = |mode: u8, f: &mut dyn FnMut(&mut Conn)| {
        let bytes = delta(&mut conn, |c| f(c));
        for chunk in [0u8, 1, 5] {
            seeds.add(mode, chunk, &bytes);
        }
        bytes
    };

    // Simple queries.
    let s1 = capture(2, &mut |c| c.exec("select 1").unwrap());
    capture(2, &mut |c| assert!(c.exec("select 1/0").is_err()));
    capture(2, &mut |c| c.exec("select 1; select 2 as a, 'x'; do $$ begin raise notice 'hi'; end $$").unwrap());
    capture(2, &mut |c| c.exec("").unwrap());

    // Prepare: text param/col, error, enum param (pg_type lookups follow), no params.
    let p1 = capture(3, &mut |c| {
        c.query("select $1", &[]);
    });
    capture(3, &mut |c| {
        let _ = c.query("selec", &[]);
    });
    capture(3, &mut |c| {
        let _ = c.query("select $1::pg_temp.mood, $1::int4[]", &[]);
    });
    capture(3, &mut |c| {
        let _ = c.query("select 1 where false", &[]);
    });

    // Execute against a 2-column, 1-parameter statement: text column, int4 column.
    let mut e1 = Vec::new();
    for (sql, param) in [
        ("select $1::text as a, 7::int4 as b", RawBytes(b"x".to_vec())),
        ("select md5(g::text), g::int4 from generate_series(1, $1::int4) g", RawBytes(6i32.to_be_bytes().to_vec())),
        ("select md5(g::text), (10 / (g - 3))::int4 from generate_series(1, $1::int4) g", RawBytes(6i32.to_be_bytes().to_vec())),
        ("select $1::text, null::int4 as n", RawBytes(b"y".to_vec())),
        ("select $1::int4, 1::int4 where $1::int4 < 0", RawBytes(1i32.to_be_bytes().to_vec())),
    ] {
        let client = conn.client.clone();
        let st = conn.run(async move { client.prepare(sql).await.unwrap() });
        let bytes = delta(&mut conn, |c| {
            let client = c.client.clone();
            c.run(async move {
                use futures_util::StreamExt as _;
                let stream = client.query_raw(&st, [raw(&param)]).await.unwrap();
                let mut stream = Box::pin(stream);
                while stream.next().await.is_some() {}
            });
        });
        for chunk in [0u8, 1, 4] {
            seeds.add(4, chunk, &bytes);
        }
        e1 = bytes;
    }
    // Combined scenarios: execute then prepare (7), three pipelined (5), closers (6).
    let mut m7 = e1.clone();
    m7.extend(&p1);
    seeds.add(7, 0, &m7);
    let mut m5 = p1.clone();
    m5.extend(&s1);
    m5.extend(&p1);
    seeds.add(5, 0, &m5);
    seeds.add(5, 3, &m5);
    let mut m6 = be::close_complete();
    m6.extend(be::close_complete());
    m6.extend(be::ready(b'I'));
    m6.extend(&p1);
    m6.extend(&s1);
    seeds.add(6, 0, &m6);
    let _ = std::io::stdout().flush();
}

struct Ffi {
    h: *mut FfiConn,
    stream: TcpStream,
    fed: Vec<u8>,
    status: i32,
}

impl Ffi {
    fn open(dsn: &str) -> Ffi {
        let c = CString::new(dsn).unwrap();
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_open(c.as_ptr() as *const u8, std::ptr::null(), &mut err) };
        assert!(!h.is_null());
        let t = unsafe { ffi_conn_target(h) };
        let target: serde_json::Value = serde_json::from_str(unsafe { CStr::from_ptr(t as *const _) }.to_str().unwrap()).unwrap();
        unsafe { ffi_free_string(t) };
        let stream = TcpStream::connect((target["targets"][0]["host"].as_str().unwrap(), target["targets"][0]["port"].as_u64().unwrap() as u16)).unwrap();
        let mut f = Ffi { h, stream, fed: Vec::new(), status: 0 };
        f.status = unsafe { ffi_conn_feed(h, [].as_ptr(), 0) };
        f.flush();
        while f.status & 2 == 0 {
            f.pump();
        }
        f.fed.clear();
        f
    }

    fn flush(&mut self) {
        let mut len = 0usize;
        let p = unsafe { ffi_conn_out(self.h, &mut len) };
        if !p.is_null() {
            self.stream.write_all(unsafe { std::slice::from_raw_parts(p, len) }).unwrap();
        }
    }

    fn pump(&mut self) {
        let mut buf = vec![0u8; 65536];
        let n = self.stream.read(&mut buf).unwrap();
        assert!(n > 0, "server closed");
        self.fed.extend_from_slice(&buf[..n]);
        self.status = unsafe { ffi_conn_feed(self.h, buf.as_ptr(), n) };
        self.flush();
    }

    fn run(&mut self, sql: &str, params: Option<&str>, begin: bool, many: bool, defer: bool) -> String {
        let sql = CString::new(sql).unwrap();
        let params = params.map(|p| CString::new(p).unwrap());
        let pp = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
        self.status = unsafe { ffi_conn_submit(self.h, sql.as_ptr() as *const u8, pp, begin as i32, many as i32, defer as i32) };
        self.flush();
        while self.status & 1 == 0 {
            self.pump();
        }
        let mut len = 0usize;
        let p = unsafe { ffi_conn_result(self.h, &mut len) };
        self.status &= !1;
        String::from_utf8(unsafe { std::slice::from_raw_parts(p, len) }.to_vec()).unwrap()
    }
}

impl Drop for Ffi {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.h) };
    }
}

#[test]
#[ignore]
fn write_ffi_feed_seeds() {
    let dsn = need_db!();
    let mut seeds = Seeds::new("ffi_feed");
    // The handshake against the real server (SCRAM) and a trust greeting.
    let c = Conn::connect(&dsn, Plan::Whole).unwrap();
    seeds.add(8, 0, &c.recv);
    seeds.add(8, 2, &c.recv);
    seeds.add(8, 0, &be::greeting());
    drop(c);

    let mut f = Ffi::open(&dsn);
    for setup in [
        "create temp table t (a int4, b text)",
        "create type pg_temp.mood as enum ('sad', 'happy')",
        "drop table if exists x",
    ] {
        let r = f.run(setup, None, false, false, false);
        assert!(!r.contains("\"error\""), "{setup}: {r}");
    }
    for (i, case) in harness::FFI_CASES.iter().enumerate() {
        for (begin, defer) in [(false, false), (true, false), (false, true)] {
            if case.sql.starts_with("create table") {
                f.run("drop table if exists x", None, false, false, false);
            }
            f.fed.clear();
            let r = f.run(case.sql, case.params, begin, case.many, defer);
            assert!(!r.contains("\"error\"") || i == 4 && false, "case {i}: {r}");
            let flags = i as u8 | (u8::from(begin) << 4) | (u8::from(defer) << 5);
            let bytes = f.fed.clone();
            for chunk in [0u8, 1, 6] {
                seeds.add(flags, chunk, &bytes);
            }
            if case.sql.starts_with("create table") {
                f.run("drop table if exists x", None, false, false, false);
            }
        }
    }
    // Large result for the deferred path, and an error mid-result.
    f.fed.clear();
    let _ = f.run("select g, md5(g::text) from generate_series(1, 600) g", None, false, false, true);
    seeds.add(1 | 32, 0, &f.fed.clone());
    f.fed.clear();
    let _ = f.run("select 1/(g-3) from generate_series(1, 6) g", None, false, false, false);
    seeds.add(1, 0, &f.fed.clone());
    f.fed.clear();
    let _ = f.run("selec", None, false, false, false);
    seeds.add(0, 0, &f.fed.clone());
}
