//! Inside a transaction block the engine must never answer a failed Parse with `ROLLBACK`:
//! that ends the caller's transaction and discards its writes. These tests drive the
//! `ffi_conn_*` functions against a small scripted PostgreSQL (no server needed) that models
//! the transaction status, savepoints and the abort a failed statement causes, and assert the
//! exact messages the engine sends and the state the "server" is left in.
mod common;

use std::collections::HashMap;
use std::ffi::CString;

use common::backend as be;
use common::*;
use sqlahydrate::*;

const ST_RESULT: i32 = 1;
const ST_READY: i32 = 2;
const ST_OUT: i32 = 4;

#[derive(Clone, Copy)]
enum Kind {
    /// `jsonb_build_object($1, $2)`: no inference (42P18) until TEXT is declared for both
    Json,
    /// `... $1::int4`: inferred
    Int,
    /// no parameters
    Plain,
}

/// A scripted backend: tracks the ReadyForQuery status, the savepoints and what was sent.
struct Server {
    status: u8,
    savepoints: Vec<String>,
    log: Vec<String>,
    /// `ROLLBACK` seen while a transaction block was open: the data loss
    rollbacks_of_a_block: usize,
    statements: HashMap<String, Kind>,
    group: Vec<(u8, Vec<u8>)>,
    /// A `BEGIN` sent as the extended protocol's Parse / Bind / Execute with no Sync
    /// (`begin` of `ffi_conn_submit`) is being served: it opens the block at once, as PostgreSQL
    /// does for a transaction statement, and is answered without waiting for a Sync.
    begin_message: bool,
}

fn cstr(body: &[u8]) -> (String, &[u8]) {
    let end = body.iter().position(|&b| b == 0).unwrap();
    (String::from_utf8(body[..end].to_vec()).unwrap(), &body[end + 1..])
}

fn kind_of(sql: &str) -> Kind {
    if sql.contains("jsonb_build_object") {
        Kind::Json
    } else if sql.contains("int4") {
        Kind::Int
    } else {
        Kind::Plain
    }
}

impl Server {
    fn new(status: u8) -> Server {
        Server { status, savepoints: Vec::new(), log: Vec::new(), rollbacks_of_a_block: 0, statements: HashMap::new(), group: Vec::new(), begin_message: false }
    }

    fn in_block(&self) -> bool {
        self.status != b'I'
    }

    fn fail(&mut self, code: &str, message: &str) -> Vec<u8> {
        if self.status == b'T' {
            self.status = b'E';
        }
        be::error("ERROR", code, message, None, None)
    }

    /// One statement of a simple query; the reply without the ReadyForQuery.
    fn simple_statement(&mut self, sql: &str) -> Vec<u8> {
        let upper = sql.trim().to_uppercase();
        if upper == "BEGIN" {
            self.status = b'T';
            return be::command_complete("BEGIN");
        }
        if upper == "ROLLBACK" {
            if self.in_block() {
                self.rollbacks_of_a_block += 1;
            }
            self.status = b'I';
            self.savepoints.clear();
            return be::command_complete("ROLLBACK");
        }
        if upper == "COMMIT" {
            self.status = b'I';
            self.savepoints.clear();
            return be::command_complete("COMMIT");
        }
        if let Some(name) = upper.strip_prefix("SAVEPOINT ") {
            if self.status == b'E' {
                return self.fail("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            }
            self.savepoints.push(name.to_lowercase());
            return be::command_complete("SAVEPOINT");
        }
        if let Some(name) = upper.strip_prefix("ROLLBACK TO SAVEPOINT ") {
            let name = name.to_lowercase();
            let Some(at) = self.savepoints.iter().rposition(|s| *s == name) else {
                return self.fail("3B001", "savepoint does not exist");
            };
            self.savepoints.truncate(at + 1);
            self.status = b'T';
            return be::command_complete("ROLLBACK");
        }
        if let Some(name) = upper.strip_prefix("RELEASE SAVEPOINT ") {
            if self.status == b'E' {
                return self.fail("25P02", "current transaction is aborted, commands ignored until end of transaction block");
            }
            let name = name.to_lowercase();
            let Some(at) = self.savepoints.iter().rposition(|s| *s == name) else {
                return self.fail("3B001", "savepoint does not exist");
            };
            self.savepoints.truncate(at);
            return be::command_complete("RELEASE");
        }
        panic!("the script does not know the simple query {sql:?}");
    }

    /// The reply to one frontend message (empty until a Sync completes an extended group).
    fn reply(&mut self, tag: u8, body: &[u8]) -> Vec<u8> {
        match tag {
            b'Q' => {
                let (sql, _) = cstr(body);
                self.log.push(format!("Q:{sql}"));
                let mut out = Vec::new();
                for statement in sql.split(';').filter(|s| !s.trim().is_empty()) {
                    let reply = self.simple_statement(statement);
                    let failed = reply[0] == b'E';
                    out.extend(reply);
                    if failed {
                        break;
                    }
                }
                out.extend(be::ready(self.status));
                out
            }
            b'S' => {
                self.log.push("S".into());
                let group = std::mem::take(&mut self.group);
                let mut out = Vec::new();
                for (tag, body) in group {
                    match tag {
                        b'P' => {
                            if self.status == b'E' {
                                out.extend(self.fail("25P02", "current transaction is aborted, commands ignored until end of transaction block"));
                                break;
                            }
                            let (name, rest) = cstr(&body);
                            let (sql, rest) = cstr(rest);
                            let declared = u16::from_be_bytes([rest[0], rest[1]]);
                            if sql.starts_with("selec ") {
                                out.extend(self.fail("42601", "syntax error at or near \"selec\""));
                                break;
                            }
                            let kind = kind_of(&sql);
                            if matches!(kind, Kind::Json) && declared == 0 {
                                out.extend(self.fail("42P18", "could not determine data type of parameter $1"));
                                break;
                            }
                            self.statements.insert(name, kind);
                            out.extend(be::parse_complete());
                        }
                        b'D' => {
                            assert_eq!(body[0], b'S');
                            let (name, _) = cstr(&body[1..]);
                            match self.statements[&name] {
                                Kind::Json => {
                                    out.extend(be::param_desc(&[25, 25]));
                                    out.extend(be::row_desc(&[("j", 25)]));
                                }
                                Kind::Int => {
                                    out.extend(be::param_desc(&[23]));
                                    out.extend(be::row_desc(&[("i", 23)]));
                                }
                                Kind::Plain => {
                                    out.extend(be::param_desc(&[]));
                                    out.extend(be::row_desc(&[("n", 23)]));
                                }
                            }
                        }
                        b'B' => {
                            let (_, rest) = cstr(&body);
                            let (name, _) = cstr(rest);
                            out.extend(be::bind_complete());
                            let cell: Vec<u8> = match self.statements[&name] {
                                Kind::Json => b"{\"k\": \"5\"}".to_vec(),
                                Kind::Int | Kind::Plain => 1i32.to_be_bytes().to_vec(),
                            };
                            out.extend(be::data_row(&[Some(&cell)]));
                            out.extend(be::command_complete("SELECT 1"));
                        }
                        b'E' | b'C' => {}
                        other => panic!("the script does not know the message {:?}", other as char),
                    }
                }
                // a failed statement of an implicit transaction ends it; inside a block it aborts it
                out.extend(be::ready(self.status));
                out
            }
            b'B' | b'E' if self.begin_message => {
                self.log.push((tag as char).to_string());
                if tag == b'B' {
                    return be::bind_complete();
                }
                self.begin_message = false;
                be::command_complete("BEGIN")
            }
            b'P' => {
                let (_, rest) = cstr(body);
                let (sql, rest) = cstr(rest);
                if sql == "BEGIN" {
                    self.log.push("P:BEGIN".into());
                    self.begin_message = true;
                    self.status = b'T';
                    return be::parse_complete();
                }
                let oids: Vec<u32> = (0..u16::from_be_bytes([rest[0], rest[1]]) as usize)
                    .map(|i| u32::from_be_bytes(rest[2 + 4 * i..6 + 4 * i].try_into().unwrap()))
                    .collect();
                self.log.push(format!("P:{sql}:{oids:?}"));
                self.group.push((tag, body.to_vec()));
                Vec::new()
            }
            other => {
                self.log.push((other as char).to_string());
                self.group.push((tag, body.to_vec()));
                Vec::new()
            }
        }
    }
}

struct Conn {
    h: *mut FfiConn,
    server: Server,
}

impl Conn {
    /// Connect, then leave the server (and the engine, which learns it from the ReadyForQuery
    /// it is sent) in `status`.
    fn open(status: u8) -> Conn {
        let dsn = CString::new("postgresql://u:pw@127.0.0.1:1/db").unwrap();
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
        assert!(!h.is_null() && err.is_null());
        let mut conn = Conn { h, server: Server::new(b'I') };
        conn.out();
        let st = unsafe { ffi_conn_feed(h, be::greeting().as_ptr(), be::greeting().len()) };
        assert_eq!(st & ST_READY, ST_READY);
        if status != b'I' {
            conn.server.status = status;
            conn.feed(&be::ready(status));
        }
        conn
    }

    fn out(&mut self) -> Vec<u8> {
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_out(self.h, &mut len) };
        if ptr.is_null() {
            return Vec::new();
        }
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    }

    fn feed(&mut self, data: &[u8]) -> i32 {
        unsafe { ffi_conn_feed(self.h, data.as_ptr(), data.len()) }
    }

    /// Serve every request the engine writes until it waits for the result.
    fn pump(&mut self, mut status: i32) -> String {
        loop {
            if status & ST_RESULT != 0 {
                let mut len = 0usize;
                let ptr = unsafe { ffi_conn_result(self.h, &mut len) };
                assert!(!ptr.is_null());
                return String::from_utf8(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()).unwrap();
            }
            let written = self.out();
            assert!(!written.is_empty(), "the engine waits for a reply the script never sent (log: {:?})", self.server.log);
            for (tag, body) in split_tagged(&written) {
                let reply = self.server.reply(tag, &body);
                if !reply.is_empty() {
                    status = self.feed(&reply);
                }
            }
        }
    }

    fn statement(&mut self, sql: &str, params: &str, begin: bool) -> serde_json::Value {
        let sql = CString::new(sql).unwrap();
        let params = CString::new(params).unwrap();
        let status = unsafe {
            ffi_conn_submit(self.h, sql.as_ptr() as *const u8, params.as_ptr() as *const u8, i32::from(begin), 0, 0)
        };
        assert_eq!(status & ST_OUT, ST_OUT);
        serde_json::from_str(&self.pump(status)).unwrap()
    }

    fn pipeline(&mut self, statements: &serde_json::Value) -> serde_json::Value {
        let payload = CString::new(statements.to_string()).unwrap();
        let status = unsafe { ffi_conn_submit_pipeline(self.h, payload.as_ptr() as *const u8, 0) };
        serde_json::from_str(&self.pump(status)).unwrap()
    }

    fn pipeline_begin(&mut self, statements: &serde_json::Value) -> serde_json::Value {
        let payload = CString::new(statements.to_string()).unwrap();
        let status = unsafe { ffi_conn_submit_pipeline(self.h, payload.as_ptr() as *const u8, 1) };
        serde_json::from_str(&self.pump(status)).unwrap()
    }

    fn engine_status(&self) -> u8 {
        unsafe { ffi_conn_txn_status(self.h) as u8 }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.h) };
    }
}

const JSON: &str = "select jsonb_build_object($1, $2)";

// -- the status the engine tracks ---------------------------------------------------------------

#[test]
fn the_engine_tracks_the_readyforquery_status() {
    let mut conn = Conn::open(b'I');
    assert_eq!(conn.engine_status(), b'I');
    conn.feed(&be::ready(b'T'));
    assert_eq!(conn.engine_status(), b'T');
    conn.feed(&be::ready(b'E'));
    assert_eq!(conn.engine_status(), b'E');
    conn.feed(&be::ready(b'I'));
    assert_eq!(conn.engine_status(), b'I');
    assert_eq!(unsafe { ffi_conn_txn_status(std::ptr::null_mut()) }, 0);
}

// -- a statement the server cannot type, in a block ---------------------------------------------

#[test]
fn a_failed_inference_in_a_block_is_undone_to_a_savepoint_never_rolled_back() {
    let mut conn = Conn::open(b'T');
    let v = conn.statement(JSON, r#"["k", 5]"#, false);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(v["rows"].as_array().unwrap().len(), 1);
    assert_eq!(
        conn.server.log,
        [
            "Q:SAVEPOINT pgflowrs_fit".to_string(),
            format!("P:{JSON}:[]"),
            "D".into(),
            "S".into(),
            "Q:ROLLBACK TO SAVEPOINT pgflowrs_fit".into(),
            format!("P:{JSON}:[25, 25]"),
            "D".into(),
            "S".into(),
            "Q:RELEASE SAVEPOINT pgflowrs_fit".into(),
            "B".into(),
            "E".into(),
            "S".into(),
        ]
    );
    assert_eq!(conn.server.rollbacks_of_a_block, 0, "the block's writes were discarded");
    assert_eq!(conn.server.status, b'T', "the block is still open");
    assert!(conn.server.savepoints.is_empty(), "the driver's savepoint is released");
    assert_eq!(conn.engine_status(), b'T');
}

#[test]
fn a_null_in_a_block_is_recovered_behind_a_savepoint() {
    let mut conn = Conn::open(b'T');
    // the null makes every prepare failure recoverable; the script fails the first (no types)
    let v = conn.statement(JSON, r#"[null, 5]"#, false);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0);
    assert_eq!(conn.server.status, b'T');
    assert!(conn.server.savepoints.is_empty());
}

#[test]
fn the_first_statement_of_a_block_runs_behind_a_savepoint_in_the_block_its_begin_opened() {
    let mut conn = Conn::open(b'I');
    let v = conn.statement(JSON, r#"["k", 5]"#, true);
    assert!(v.get("error").is_none(), "{v}");
    // the BEGIN leaves as P B E with no Sync, the savepoint right behind it, then the Parse
    assert_eq!(conn.server.log[..4], ["P:BEGIN", "B", "E", "Q:SAVEPOINT pgflowrs_fit"], "{:?}", conn.server.log);
    assert!(!conn.server.log.iter().any(|m| m == "Q:ROLLBACK"), "{:?}", conn.server.log);
    assert_eq!(conn.server.rollbacks_of_a_block, 0, "the BEGIN the flight opened was rolled away");
    assert_eq!(conn.server.status, b'T', "the statement runs in the block its begin opened");
    assert!(conn.server.savepoints.is_empty());
    assert_eq!(conn.engine_status(), b'T');
}

#[test]
fn the_first_statement_of_a_block_that_cannot_be_recovered_leaves_the_block_aborted_and_the_engine_says_so() {
    let mut conn = Conn::open(b'I');
    let v = conn.statement("selec $1", r#"[1]"#, true);
    assert_eq!(v["error"]["sqlstate"], "42601", "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0);
    assert_eq!(conn.server.status, b'E');
    assert_eq!(conn.engine_status(), b'E', "the status of the Sync finish_begin waited for");
    let v = conn.statement("rollback", "[]", false);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(conn.engine_status(), b'I');
}

#[test]
fn the_first_statement_of_a_block_with_no_parameters_needs_no_savepoint() {
    let mut conn = Conn::open(b'I');
    let v = conn.statement("select 1", "[]", true);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(conn.server.log, ["P:BEGIN", "B", "E", "P:select 1:[]", "D", "S", "B", "E", "S"]);
    assert_eq!(conn.engine_status(), b'T');
}

#[test]
fn the_first_statement_of_a_block_cached_needs_no_savepoint() {
    let mut conn = Conn::open(b'I');
    conn.statement("select $1::int4", "[1]", false);
    conn.server.log.clear();
    let v = conn.statement("select $1::int4", "[2]", true);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(conn.server.log, ["P:BEGIN", "B", "E", "B", "E", "S"]);
    assert_eq!(conn.engine_status(), b'T');
}

#[test]
fn a_statement_that_fails_for_another_reason_aborts_the_block_as_the_server_has_it() {
    let mut conn = Conn::open(b'T');
    let v = conn.statement("selec $1", r#"[1]"#, false);
    assert_eq!(v["error"]["sqlstate"], "42601", "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0);
    assert_eq!(conn.server.status, b'E', "aborted until the caller rolls back");
    assert_eq!(conn.engine_status(), b'E');
    // the caller's ROLLBACK TO a savepoint of its own would clear it; the next statement does not
    let v = conn.statement("select 1::int4", "[]", false);
    assert_eq!(v["error"]["sqlstate"], "25P02", "{v}");
    assert_eq!(conn.server.status, b'E');
}

#[test]
fn a_statement_without_parameters_needs_no_savepoint() {
    let mut conn = Conn::open(b'T');
    let v = conn.statement("select 1", "[]", false);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(conn.server.log, ["P:select 1:[]", "D", "S", "B", "E", "S"]);
}

#[test]
fn a_statement_in_an_aborted_block_reports_the_aborted_block_and_leaves_it_aborted() {
    let mut conn = Conn::open(b'E');
    let v = conn.statement(JSON, r#"["k", 5]"#, false);
    assert_eq!(v["error"]["sqlstate"], "25P02", "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0);
    assert_eq!(conn.server.status, b'E');
}

#[test]
fn the_savepoint_is_not_taken_again_for_a_cached_statement() {
    let mut conn = Conn::open(b'T');
    conn.statement("select $1::int4", "[1]", false);
    conn.server.log.clear();
    conn.statement("select $1::int4", "[2]", false);
    assert_eq!(conn.server.log, ["B", "E", "S"]);
}

// -- outside a block nothing changed -----------------------------------------------------------------

#[test]
fn outside_a_block_the_recovery_is_still_a_rollback_and_a_retry() {
    let mut conn = Conn::open(b'I');
    let v = conn.statement(JSON, r#"["k", 5]"#, false);
    assert!(v.get("error").is_none(), "{v}");
    assert_eq!(
        conn.server.log,
        [
            format!("P:{JSON}:[]"),
            "D".into(),
            "S".into(),
            "Q:ROLLBACK".to_string(),
            format!("P:{JSON}:[25, 25]"),
            "D".into(),
            "S".into(),
            "B".into(),
            "E".into(),
            "S".into(),
        ]
    );
}

// -- a pipeline in a block ----------------------------------------------------------------------------

#[test]
fn a_pipeline_in_a_block_prepares_behind_one_savepoint_and_recovers_the_failed_statement_alone() {
    let mut conn = Conn::open(b'T');
    let v = conn.pipeline(&serde_json::json!([[JSON, ["k", 5]], ["select $1::int4", [1]]]));
    let results = v["results"].as_array().unwrap_or_else(|| panic!("{v}"));
    assert_eq!(results.len(), 2, "{v}");
    assert!(results.iter().all(|r| r.get("error").is_none()), "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0, "the block's writes were discarded");
    assert_eq!(conn.server.status, b'T');
    assert!(conn.server.savepoints.is_empty(), "{:?}", conn.server.savepoints);
    assert_eq!(conn.server.log[0], "Q:SAVEPOINT pgflowrs_fit");
    assert!(
        conn.server.log.iter().any(|m| m == "Q:ROLLBACK TO SAVEPOINT pgflowrs_fit; RELEASE SAVEPOINT pgflowrs_fit"),
        "{:?}",
        conn.server.log
    );
}

#[test]
fn a_pipeline_in_a_block_whose_prepares_all_succeed_releases_its_savepoint() {
    let mut conn = Conn::open(b'T');
    let v = conn.pipeline(&serde_json::json!([["select $1::int4", [1]], ["select $1::int4 + 1", [2]]]));
    assert!(v["results"].as_array().unwrap().iter().all(|r| r.get("error").is_none()), "{v}");
    assert_eq!(conn.server.log[0], "Q:SAVEPOINT pgflowrs_fit");
    assert!(conn.server.log.iter().any(|m| m == "Q:RELEASE SAVEPOINT pgflowrs_fit"), "{:?}", conn.server.log);
    assert_eq!(conn.server.status, b'T');
    assert!(conn.server.savepoints.is_empty());
}

#[test]
fn a_pipeline_statement_that_cannot_be_prepared_aborts_the_block_and_is_the_one_reported() {
    let mut conn = Conn::open(b'T');
    let v = conn.pipeline(&serde_json::json!([["select $1::int4", [1]], ["selec $1", [1]]]));
    assert_eq!(v["results"][1]["error"]["sqlstate"], "42601", "{v}");
    assert_eq!(conn.server.rollbacks_of_a_block, 0);
    assert_eq!(conn.server.status, b'E');
}

#[test]
fn a_pipeline_that_opens_the_block_prepares_behind_a_savepoint_in_it() {
    let mut conn = Conn::open(b'I');
    let v = conn.pipeline_begin(&serde_json::json!([[JSON, ["k", 5]], ["select $1::int4", [1]]]));
    let results = v["results"].as_array().unwrap_or_else(|| panic!("{v}"));
    assert!(results.iter().all(|r| r.get("error").is_none()), "{v}");
    assert_eq!(conn.server.log[..2], ["Q:BEGIN", "Q:SAVEPOINT pgflowrs_fit"], "{:?}", conn.server.log);
    assert_eq!(conn.server.rollbacks_of_a_block, 0, "the BEGIN the flight opened was rolled away");
    assert_eq!(conn.server.status, b'T');
    assert!(conn.server.savepoints.is_empty());
    assert_eq!(conn.engine_status(), b'T');
}
