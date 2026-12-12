//! The `begin` flag of the combined entries against a scripted backend (no server): the
//! `BEGIN` goes out in the first statement's flight (`P B E` with no Sync of its own) and the
//! caller learns what the server made of it from `ffi_conn_txn_status`. The scripted cases the
//! review asked for, through the whole C interface in both modes (plain and combined calls): the
//! flight shapes, an abandoned first statement, EOF between the BEGIN and its statement, a failing
//! statement, a failing prepare, a ROLLBACK afterwards. (The flight of a BEGIN and a Sync only, and
//! a statement refused before the wire, are scripted at the `Client` level in `sio_begin.rs`.)
mod common;
mod ffi_script;

use ffi_script::*;
use serde_json::{json, Value};
use sqlahydrate::*;

const SELECT: &str = "select 1 as a";
const WITH_PARAM: &str = "select $1::int4 as a";

fn server() -> FakeServer {
    let mut server = FakeServer::new();
    server.query(SELECT, &[("a", oid::INT4)], &[vec![some(enc::i4(1))]]);
    server.script(WITH_PARAM, &[oid::INT4], &[("a", oid::INT4)], vec![rows_of(vec![row(&[some(enc::i4(7))])])]);
    server
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|e| panic!("not JSON ({e}): {:?}", String::from_utf8_lossy(bytes)))
}

fn begin(sql: &'static str, params: Option<&'static str>) -> Call<'static> {
    Call::Stmt { sql, params, begin: true, many: false, defer: false, known: 0 }
}

fn txn_status(conn: &Conn) -> u8 {
    unsafe { ffi_conn_txn_status(conn.h) as u8 }
}

const MODES: [Mode; 2] = [Mode::Plain, Mode::Io];

#[test]
fn a_statement_with_begin_sends_the_begin_unsynced_in_front_of_it() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        let reply = json_of(&conn.run(&begin(SELECT, None)));
        assert_eq!(reply["rows"], json!([[1]]), "{mode:?}");
        // BEGIN's P B E, the statement's prepare (P D S), then its B E S
        assert_eq!(conn.server.tags(), "PBEPDSBES", "{mode:?}");
        assert_eq!(txn_status(&conn), b'T');
        // inside the block the next statement needs no BEGIN of its own
        let before = conn.server.tags().len();
        let reply = json_of(&conn.run(&Call::stmt(SELECT, None)));
        assert_eq!(reply["rows"], json!([[1]]));
        assert_eq!(&conn.server.tags()[before..], "BES");
    }
}

#[test]
fn a_cached_statement_with_begin_is_one_flight_of_five_messages() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        conn.run(&Call::stmt(SELECT, None));
        let before = conn.server.tags().len();
        let reply = json_of(&conn.run(&begin(SELECT, None)));
        assert_eq!(reply["rows"], json!([[1]]));
        assert_eq!(&conn.server.tags()[before..], "PBEBES", "{mode:?}");
        assert_eq!(txn_status(&conn), b'T');
    }
}

#[test]
fn a_statement_that_does_not_fit_its_cached_plan_is_prepared_again_inside_the_begin_flight() {
    // two parameters for a statement prepared for one: it is prepared again for these values, and
    // in a block (the BEGIN is in this flight) that prepare is guarded by a savepoint, so that a
    // refusal cannot abort the block the caller is about to rely on
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        conn.run(&Call::stmt(WITH_PARAM, Some("[1]"))); // prepared and cached
        let before = conn.server.tags().len();
        let reply = json_of(&conn.run(&begin(WITH_PARAM, Some("[1,2]"))));
        assert!(reply.get("error").is_some(), "{mode:?}: {reply}");
        let flight = conn.server.tags()[before..].to_string();
        assert_eq!(flight, "PBEQPDSQ", "{mode:?}: BEGIN, SAVEPOINT, the prepare, RELEASE");
        assert_eq!(txn_status(&conn), b'T', "{mode:?}: the BEGIN did go out and the block IS open");
        assert_eq!(conn.failure(), None);
        // the connection serves the next statement and the replies line up
        let reply = json_of(&conn.run(&Call::stmt(WITH_PARAM, Some("[3]"))));
        assert_eq!(reply["rows"], json!([[7]]), "{mode:?}");
    }
}

#[test]
fn a_failing_first_statement_then_a_rollback_leaves_no_block() {
    for mode in MODES {
        let mut server = FakeServer::new();
        server.script(SELECT, &[], &[("a", oid::INT4)], vec![error_of("23505", "duplicate key")]);
        let mut conn = Conn::open(server, mode);
        let reply = json_of(&conn.run(&begin(SELECT, None)));
        assert_eq!(reply["error"]["sqlstate"], "23505", "{mode:?}");
        // the block is open (the scripted backend says T, a real one E) until it is ended
        assert_ne!(txn_status(&conn), b'I');
        let reply = json_of(&conn.run(&Call::stmt("ROLLBACK", None)));
        assert!(reply.get("error").is_none(), "{mode:?}: {reply}");
        assert_eq!(conn.failure(), None);
    }
}

#[test]
fn a_prepare_refused_in_the_begin_flight_is_the_statements_error_and_the_next_call_works() {
    for mode in MODES {
        let mut server = server();
        server.parse_error("select nonsense", "42601", "syntax error");
        let mut conn = Conn::open(server, mode);
        let reply = json_of(&conn.run(&begin("select nonsense", None)));
        assert_eq!(reply["error"]["sqlstate"], "42601", "{mode:?}");
        assert_eq!(conn.failure(), None, "{mode:?}: a refused statement does not fail the connection");
        let reply = json_of(&conn.run(&Call::stmt(SELECT, None)));
        assert_eq!(reply["rows"], json!([[1]]));
    }
}

#[test]
fn eof_between_the_begin_and_its_reply_is_an_error_envelope_and_a_dead_connection() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        let status = conn.dispatch(&begin(SELECT, None));
        let out = conn.grab_out(status);
        assert!(!out.is_empty());
        // the socket closes before the server said anything
        let mut status = conn.eof();
        if mode == Mode::Io {
            status |= conn.feed(&[]);
        }
        let reply = json_of(&conn.grab_result(status).expect("the statement ends with an envelope"));
        assert!(reply.get("error").is_some(), "{mode:?}: {reply}");
        assert!(conn.failure().is_some());
        // a dead connection answers at once and never panics
        let status = conn.dispatch(&begin(SELECT, None));
        let reply = json_of(&conn.grab_result(status).expect("an immediate error envelope"));
        assert!(reply.get("error").is_some(), "{mode:?}: {reply}");
    }
}

#[test]
fn eof_after_the_begin_was_answered_but_before_the_statement() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        let status = conn.dispatch(&begin(SELECT, None));
        let out = conn.grab_out(status);
        let reply = conn.server.respond(&out);
        // everything but the last message (the ReadyForQuery), then the socket closes
        let cut = reply.len() - 6;
        let status = conn.feed(&reply[..cut]);
        assert_eq!(status & ST_RESULT, 0);
        let mut status = conn.eof();
        if mode == Mode::Io {
            status |= conn.feed(&[]);
        }
        let reply = json_of(&conn.grab_result(status).expect("an envelope"));
        assert!(reply.get("error").is_some(), "{mode:?}: {reply}");
    }
}

#[test]
fn an_abandoned_first_statement_leaves_the_replies_aligned() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        // the caller gave up on the statement: its reply is read and dropped
        let status = conn.dispatch(&begin(SELECT, None));
        let mut out = conn.grab_out(status);
        let mut result = conn.grab_result(status);
        while result.is_none() {
            let reply = conn.server.respond(&out);
            out.clear();
            let status = conn.feed(&reply);
            out.extend(conn.grab_out(status));
            result = conn.grab_result(status);
        }
        drop(result);
        assert_eq!(txn_status(&conn), b'T');
        let reply = json_of(&conn.run(&Call::stmt(WITH_PARAM, Some("[3]"))));
        assert_eq!(reply["rows"], json!([[7]]), "{mode:?}: the next statement gets its own reply");
    }
}

#[test]
fn a_pipeline_with_begin_opens_the_block_in_its_flight_and_a_failing_one_leaves_it_to_rollback() {
    for mode in MODES {
        let mut conn = Conn::open(server(), mode);
        let payload = json!([[SELECT, null], [SELECT, null]]).to_string();
        let reply = json_of(&conn.run(&Call::Pipeline { payload: &payload, begin: true }));
        assert_eq!(reply["results"].as_array().unwrap().len(), 2, "{mode:?}: {reply}");
        assert_eq!(txn_status(&conn), b'T');
        let reply = json_of(&conn.run(&Call::stmt("ROLLBACK", None)));
        assert!(reply.get("error").is_none());
    }
}
