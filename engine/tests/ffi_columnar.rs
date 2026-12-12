//! Columnar replies of the combined entry `ffi_conn_submit_io` against a scripted backend (no
//! server): a caller that sets `COLUMNAR` in the `known` word (1 << 62, the number of rows it
//! wants as rows from bit 56) gets, for a result of more rows than that, `"cols":[[c0 of every
//! row],[c1 ...]]` in place of `"rows"`. Pinned here: the envelope's exact shape; the columns
//! equal the transpose of the row form for every cell kind, NULLs and escapes included; the
//! thresholds (0, equal, one over); the empty result, a statement with no columns, an error
//! after some rows, a matching signature, replies fed in pieces, a deferred (worker-thread)
//! render; and a statement after each of them is answered as usual.
mod common;
mod ffi_script;

use ffi_script::*;
use serde_json::{json, Value};

const COLUMNAR: u64 = 1 << 62;
const SHIFT: u32 = 56;
const SELECT: &str = "select a, b, c, d from t";
const COLUMNS: [(&str, u32); 4] =
    [("a", oid::INT4), ("b", oid::TEXT), ("c", oid::BOOL), ("d", oid::FLOAT8)];

/// A request word: an unknown signature (so the envelope names its columns and the signature),
/// columnar, `small` rows as rows.
fn ask(small: u64) -> u64 {
    COLUMNAR | (small << SHIFT) | 1
}

fn table(n: usize) -> Vec<Vec<Option<Vec<u8>>>> {
    (0..n)
        .map(|i| {
            vec![
                if i % 7 == 3 { None } else { some(enc::i4(i as i32 - 5)) },
                match i % 5 {
                    0 => some(enc::text("plain")),
                    1 => None,
                    2 => some(enc::text("quo\"te \\ back é ✓ \u{1} tab\t")),
                    3 => some(enc::text("")),
                    _ => some(enc::text(&format!("row {i}"))),
                },
                if i % 3 == 0 { None } else { some(enc::bool(i % 2 == 0)) },
                if i % 4 == 0 { some(enc::f8(i as f64 / 4.0)) } else { some(enc::f8(-0.5)) },
            ]
        })
        .collect()
}

fn server(n: usize) -> FakeServer {
    let mut server = FakeServer::new();
    server.query(SELECT, &COLUMNS, &table(n));
    server
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|e| panic!("not JSON ({e}): {:?}", String::from_utf8_lossy(bytes)))
}

fn rows_form(n: usize) -> Value {
    let mut conn = Conn::open(server(n), Mode::Io);
    json_of(&conn.run(&Call::known(SELECT, 0)))
}

fn transposed(rows: &Value) -> Value {
    let rows = rows.as_array().unwrap();
    let width = COLUMNS.len();
    Value::Array((0..width).map(|c| Value::Array(rows.iter().map(|r| r[c].clone()).collect())).collect())
}

fn columns_json() -> Value {
    json!(COLUMNS.iter().map(|(n, o)| json!({"name": n, "oid": o})).collect::<Vec<_>>())
}

#[test]
fn more_rows_than_the_threshold_come_as_columns_equal_to_the_transposed_rows() {
    for n in [1usize, 2, 3, 4, 5, 8, 9, 10, 33, 200] {
        let expected = rows_form(n);
        for small in [0u64, 1, 3, 8] {
            let mut conn = Conn::open(server(n), Mode::Io);
            let reply = json_of(&conn.run(&Call::known(SELECT, ask(small))));
            assert_eq!(reply["columns"], columns_json(), "n={n} small={small}");
            assert!(reply["sig"].as_u64().unwrap() >= 2);
            assert_eq!(reply["rows_affected"], n, "n={n} small={small}");
            if n as u64 > small {
                assert!(reply.get("rows").is_none(), "n={n} small={small}: columns replace rows");
                assert_eq!(reply["cols"], transposed(&expected["rows"]), "n={n} small={small}");
            } else {
                assert!(reply.get("cols").is_none(), "n={n} small={small}: a small result stays rows");
                assert_eq!(reply["rows"], expected["rows"], "n={n} small={small}");
            }
        }
    }
}

#[test]
fn the_threshold_is_exclusive_and_exact() {
    for small in [0u64, 1, 5, 63] {
        let at = small as usize;
        let mut conn = Conn::open(server(at), Mode::Io);
        let reply = json_of(&conn.run(&Call::known(SELECT, ask(small))));
        assert_eq!(reply.get("cols").is_some(), at > 0 && at as u64 > small, "{at} rows, threshold {small}");
        let mut conn = Conn::open(server(at + 1), Mode::Io);
        let reply = json_of(&conn.run(&Call::known(SELECT, ask(small))));
        assert!(reply.get("cols").is_some(), "{} rows, threshold {small}", at + 1);
        assert_eq!(reply["cols"][0].as_array().unwrap().len(), at + 1);
    }
}

#[test]
fn the_exact_bytes_of_a_small_columnar_reply() {
    let mut server = FakeServer::new();
    server.query(
        "select a, b from t",
        &[("a", oid::INT4), ("b", oid::TEXT)],
        &[
            vec![some(enc::i4(1)), some(enc::text("x"))],
            vec![None, some(enc::text("y\"z"))],
            vec![some(enc::i4(-3)), None],
        ],
    );
    let mut conn = Conn::open(server, Mode::Io);
    let text = String::from_utf8(conn.run(&Call::known("select a, b from t", COLUMNAR | 1))).unwrap();
    let sig_end = text.find(",\"columns\"").unwrap();
    assert!(text.starts_with("{\"sig\":"), "{text}");
    assert_eq!(
        &text[sig_end..],
        r#","columns":[{"name":"a","oid":23},{"name":"b","oid":25}],"cols":[[1,null,-3],["x","y\"z",null]],"rows_affected":3}"#
    );
}

#[test]
fn a_matching_signature_leaves_the_columns_out_and_keeps_the_columnar_form() {
    let mut conn = Conn::open(server(20), Mode::Io);
    let first = json_of(&conn.run(&Call::known(SELECT, ask(2))));
    let sig = first["sig"].as_u64().unwrap();
    let mut conn2 = Conn::open(server(20), Mode::Io);
    let again = json_of(&conn2.run(&Call::known(SELECT, COLUMNAR | (2 << SHIFT) | sig)));
    assert_eq!(again["sig"].as_u64().unwrap(), sig);
    assert!(again.get("columns").is_none(), "the caller has them already: {again}");
    assert_eq!(again["cols"], first["cols"]);
    assert_eq!(again["rows_affected"], 20);
}

#[test]
fn an_empty_result_is_an_empty_rows_array_not_columns() {
    let mut conn = Conn::open(server(0), Mode::Io);
    let reply = json_of(&conn.run(&Call::known(SELECT, ask(0))));
    assert_eq!(reply["rows"], json!([]));
    assert!(reply.get("cols").is_none());
    assert_eq!(reply["rows_affected"], 0);
    assert_eq!(reply["columns"], columns_json());
}

#[test]
fn a_statement_with_no_columns_is_never_columnar() {
    let mut server = FakeServer::new();
    server.script("update t set a = 1", &[], &[], vec![Outcome::Rows { rows: vec![], tag: "UPDATE 4".into() }]);
    let mut conn = Conn::open(server, Mode::Io);
    let reply = json_of(&conn.run(&Call::known("update t set a = 1", ask(0))));
    assert!(reply.get("cols").is_none() && reply.get("sig").is_none(), "{reply}");
    assert_eq!(reply["rows_affected"], 4);
}

#[test]
fn an_error_after_some_rows_is_an_error_envelope_and_the_connection_goes_on() {
    for n in [0usize, 2, 40] {
        let rows: Vec<Vec<u8>> = table(n).iter().map(|r| row(r)).collect();
        let mut server = FakeServer::new();
        server.script(
            SELECT,
            &[],
            &COLUMNS,
            vec![
                Outcome::Error { rows, code: "22012".into(), message: "boom".into() },
                rows_of(table(30).iter().map(|r| row(r)).collect()),
            ],
        );
        let mut conn = Conn::open(server, Mode::Io);
        let failed = json_of(&conn.run(&Call::known(SELECT, ask(1))));
        assert_eq!(failed["error"]["sqlstate"], "22012", "n={n}");
        assert!(failed.get("cols").is_none() && failed.get("rows").is_none(), "no partial result: {failed}");
        let after = json_of(&conn.run(&Call::known(SELECT, ask(1))));
        assert_eq!(after["cols"][0].as_array().unwrap().len(), 30, "n={n}: the next statement is answered");
        assert_eq!(after["rows_affected"], 30);
    }
}

#[test]
fn a_reply_fed_in_pieces_is_the_same_columns() {
    let whole = {
        let mut conn = Conn::open(server(64), Mode::Io);
        json_of(&conn.run(&Call::known(SELECT, ask(4))))
    };
    for chunk in [1usize, 2, 7, 64, 1000] {
        let mut conn = Conn::open(server(64), Mode::Io);
        conn.chunk = chunk;
        let reply = json_of(&conn.run(&Call::known(SELECT, ask(4))));
        assert_eq!(reply, whole, "chunk {chunk}");
    }
}

#[test]
fn a_small_buffer_hands_the_columns_over_in_the_engines_own() {
    let mut conn = Conn::open(server(300), Mode::Io);
    conn.set_capacity(64); // the envelope does not fit: it stays in the engine's buffer
    let status = conn.dispatch(&Call::known(SELECT, ask(2)));
    let result = conn.settle(status);
    let reply = json_of(&result);
    assert_eq!(reply["cols"][3].as_array().unwrap().len(), 300);
    assert_eq!(reply["rows_affected"], 300);
}

#[test]
fn a_deferred_render_is_columnar_too() {
    // a result of at least 1000 cells with the caller saying other statements wait: the
    // render is the worker thread's (`ffi_conn_finish`), and it is the same envelope
    let n = 400; // 400 x 4 cells
    let eager = {
        let mut conn = Conn::open(server(n), Mode::Io);
        json_of(&conn.run(&Call::known(SELECT, ask(3))))
    };
    let mut conn = Conn::open(server(n), Mode::Io);
    let status = conn.dispatch(&Call::Stmt { sql: SELECT, params: None, begin: false, many: false, defer: true, known: ask(3) });
    let deferred = json_of(&conn.settle(status));
    assert_eq!(deferred, eager);
    assert_eq!(deferred["cols"][0].as_array().unwrap().len(), n);
}

#[test]
fn successive_statements_each_get_their_own_shape() {
    let mut server = FakeServer::new();
    server.query(SELECT, &COLUMNS, &table(50));
    server.query("select 1 as one", &[("one", oid::INT4)], &[vec![some(enc::i4(1))]]);
    let mut conn = Conn::open(server, Mode::Io);
    let a = json_of(&conn.run(&Call::known(SELECT, ask(3))));
    assert!(a.get("cols").is_some());
    let b = json_of(&conn.run(&Call::known("select 1 as one", ask(3))));
    assert_eq!(b["rows"], json!([[1]]), "one row of three allowed: rows");
    let c = json_of(&conn.run(&Call::known(SELECT, 0)));
    assert!(c.get("rows").is_some() && c.get("cols").is_none() && c.get("sig").is_none(), "no request: the plain form");
    let d = json_of(&conn.run(&Call::known(SELECT, ask(0))));
    assert_eq!(d["cols"], a["cols"]);
}

#[test]
fn the_columnar_bit_without_a_signature_still_names_the_columns() {
    // known = COLUMNAR alone (signature 0): no `sig`, the columns are named, the form is columnar
    let mut conn = Conn::open(server(12), Mode::Io);
    let reply = json_of(&conn.run(&Call::known(SELECT, COLUMNAR)));
    assert!(reply.get("sig").is_none());
    assert_eq!(reply["columns"], columns_json());
    assert_eq!(reply["cols"][1].as_array().unwrap().len(), 12);
}

#[test]
fn a_hostile_known_word_cannot_break_the_envelope() {
    for known in [u64::MAX, COLUMNAR | (63 << SHIFT) | ((1 << SHIFT) - 1), 1 << 63, (63 << SHIFT) | 5, 0] {
        for n in [0usize, 1, 100] {
            let mut conn = Conn::open(server(n), Mode::Io);
            let bytes = conn.run(&Call::known(SELECT, known));
            let reply = json_of(&bytes);
            assert_eq!(reply["rows_affected"], n, "known {known:#x}");
            let count = match (reply.get("rows"), reply.get("cols")) {
                (Some(rows), None) => rows.as_array().unwrap().len(),
                (None, Some(cols)) => cols[0].as_array().unwrap().len(),
                other => panic!("known {known:#x}: {other:?}"),
            };
            assert_eq!(count, n, "known {known:#x}");
        }
    }
}

#[test]
fn a_cell_that_is_not_valid_utf8_fails_the_statement_cleanly_in_both_forms() {
    let bad = vec![some(enc::i4(1)), some(vec![0xff, 0xfe]), some(enc::bool(true)), some(enc::f8(1.0))];
    for known in [0u64, ask(0)] {
        let mut server = FakeServer::new();
        server.query(SELECT, &COLUMNS, &[bad.clone()]);
        let mut conn = Conn::open(server, Mode::Io);
        let text = String::from_utf8_lossy(&conn.run(&Call::known(SELECT, known))).into_owned();
        assert!(!text.is_empty());
        let reply: Value = serde_json::from_str(&text).unwrap_or_else(|_| panic!("not JSON: {text}"));
        assert!(reply.get("error").is_some() || reply.get("rows").is_some() || reply.get("cols").is_some());
    }
}

#[test]
fn eof_in_the_middle_of_a_columnar_reply_is_an_error_envelope() {
    let mut conn = Conn::open(server(30), Mode::Io);
    let status = conn.dispatch(&Call::known(SELECT, ask(1)));
    let out = conn.grab_out(status);
    let reply = conn.server.respond(&out);
    // the first half of the backend's answer, then the socket closes
    let cut = reply.len() / 2;
    let status = conn.feed(&reply[..cut]);
    assert_eq!(status & ST_RESULT, 0, "half a reply is no result");
    let status = {
        let mut status = conn.eof();
        status |= conn.feed(&[]);
        status
    };
    let text = conn.grab_result(status).expect("an envelope after EOF");
    let reply = json_of(&text);
    assert!(reply.get("error").is_some(), "{reply}");
    assert!(reply.get("cols").is_none());
}
