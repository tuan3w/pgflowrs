//! The one-call entries of the caller-owned-socket mode (`ffi_conn_submit_io`, `ffi_conn_feed_io`
//! and the pipeline / independent / json variants): the `io` array (`io[0..1]` the request bytes
//! left unsent, `io[2]` the envelope length, `io[3]` its pointer or 0 when it was copied to the
//! buffer `io[4]`/`io[5]` name, `io[6]` the columns signature the caller knows), the status bits
//! (`ST_DEFERRED` = 16), `fd < 0` meaning "do not write", a real socketpair for the write path
//! including a partial write, and the `{"sig":N,"rows":[` form of the envelope.
//!
//! The scripted tests need no server; the ones with `need_db!` use PGFLOWRS_TEST_DSN.
mod common;
mod ffi_script;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::fd::AsRawFd as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::backend as be;
use ffi_script::*;
use serde_json::{json, Value};
use sqlahydrate::*;

const SELECT: &str = "select 1 as a, 'x' as b";
const SELECT_ENVELOPE: &str = r#"{"columns":[{"name":"a","oid":23},{"name":"b","oid":25}],"rows":[[1,"x"]],"rows_affected":1}"#;

fn select_server() -> FakeServer {
    let mut server = FakeServer::new();
    server.query(SELECT, &[("a", oid::INT4), ("b", oid::TEXT)], &[vec![some(enc::i4(1)), some(enc::text("x"))]]);
    server
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|e| panic!("not JSON ({e}): {:?}", String::from_utf8_lossy(bytes)))
}

fn numbers_server(rows: usize) -> FakeServer {
    let mut server = FakeServer::new();
    let rows: Vec<Vec<Option<Vec<u8>>>> = (0..rows).map(|i| vec![some(enc::i4(i as i32))]).collect();
    server.query("select n from t", &[("n", oid::INT4)], &rows);
    server
}

// -- the io array ------------------------------------------------------------------------------------

#[test]
fn submit_io_without_a_socket_hands_back_the_whole_request() {
    let mut plain = Conn::open(select_server(), Mode::Plain);
    let status = plain.dispatch(&Call::stmt(SELECT, None));
    let reference = plain.grab_out(status);
    assert_eq!(common::tags(&common::split_tagged(&reference)), "PDS");

    let mut conn = Conn::open(select_server(), Mode::Io);
    conn.io[..4].fill(0xDEAD);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    assert_eq!(status & ST_OUT, ST_OUT);
    assert_eq!(status & (ST_RESULT | ST_FAILED), 0);
    assert_ne!(conn.io[0], 0);
    assert_eq!(conn.io[1], reference.len());
    assert_eq!(conn.io[2], 0, "no result yet");
    assert_eq!(conn.io[3], 0);
    assert_eq!(conn.grab_out(status), reference);
    // the request was taken: nothing is left for the separate entry
    let mut len = 0usize;
    assert!(unsafe { ffi_conn_out(conn.h, &mut len) }.is_null() && len == 0);
}

#[test]
fn a_call_with_nothing_to_report_clears_the_output_fields() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    conn.io[1..4].fill(usize::MAX);
    let status = conn.feed(&[]);
    assert_eq!(status & (ST_OUT | ST_RESULT), 0);
    assert_eq!(conn.io[1..4], [0, 0, 0]);
    // a Notice is no result and no request
    conn.io[1..4].fill(usize::MAX);
    let status = conn.feed(&be::notice("hello"));
    assert_eq!(status & (ST_OUT | ST_RESULT), 0);
    assert_eq!(conn.io[1..4], [0, 0, 0]);
}

#[test]
fn the_envelope_is_copied_to_the_callers_buffer_when_it_fits_and_pointed_to_otherwise() {
    let len = SELECT_ENVELOPE.len();
    for (capacity, copied) in [(1 << 16, true), (len + 1, true), (len, true), (len - 1, false), (1, false), (0, false)] {
        let mut conn = Conn::open(select_server(), Mode::Io);
        conn.set_capacity(capacity);
        conn.buf.fill(0xEE);
        let status = conn.dispatch(&Call::stmt(SELECT, None));
        let mut out = conn.grab_out(status);
        let mut result = None;
        while result.is_none() {
            let reply = conn.server.respond(&out);
            out.clear();
            let status = conn.feed(&reply);
            out = conn.grab_out(status);
            if status & ST_RESULT != 0 {
                assert_eq!(conn.io[2], len, "capacity {capacity}");
                assert_eq!(conn.io[3] == 0, copied, "capacity {capacity}");
                assert_eq!(status & ST_OUT, 0);
                if copied {
                    assert_eq!(&conn.buf[..len], SELECT_ENVELOPE.as_bytes());
                    assert!(conn.buf[len..].iter().all(|b| *b == 0xEE), "nothing is written past the envelope");
                } else {
                    assert!(conn.buf.iter().all(|b| *b == 0xEE), "nothing is copied when it does not fit");
                    let pointed = unsafe { std::slice::from_raw_parts(conn.io[3] as *const u8, len) };
                    assert_eq!(pointed, SELECT_ENVELOPE.as_bytes());
                }
                result = Some(());
            }
        }
    }
}

#[test]
fn a_result_is_reported_once_and_not_left_for_the_separate_entry() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    let first = conn.run_str(&Call::stmt(SELECT, None));
    assert_eq!(first, SELECT_ENVELOPE);
    let mut len = 0usize;
    assert!(unsafe { ffi_conn_result(conn.h, &mut len) }.is_null() && len == 0, "the combined call took it");
    let status = conn.feed(&[]);
    assert_eq!(status & ST_RESULT, 0);
    assert_eq!(conn.io[2], 0);

    // the other way round: a result the separate entry reports is not in io
    let mut conn = Conn::open(select_server(), Mode::Plain);
    assert_eq!(conn.run_str(&Call::stmt(SELECT, None)), SELECT_ENVELOPE);
}

#[test]
fn io_and_plain_entries_give_the_same_bytes_for_every_call_and_split() {
    let payload = json!([[SELECT, null], [SELECT, null]]).to_string();
    let calls = [
        ("statement", Call::stmt(SELECT, None)),
        ("pipeline", Call::pipeline(&payload)),
        ("independent", Call::independent(&payload)),
    ];
    for (name, call) in &calls {
        let mut expected: Option<String> = None;
        for mode in [Mode::Plain, Mode::Io] {
            for chunk in [0, 1, 2, 5, 64] {
                let mut conn = Conn::open(select_server(), mode);
                conn.chunk = chunk;
                let got = conn.run_str(call);
                json_of(got.as_bytes());
                match &expected {
                    Some(e) => assert_eq!(&got, e, "{name} {mode:?} chunk {chunk}"),
                    None => expected = Some(got),
                }
            }
        }
    }
}

#[test]
fn the_flags_of_submit_io_are_begin_many_and_defer() {
    // bit 0: BEGIN goes down the wire with the statement
    let mut conn = Conn::open(select_server(), Mode::Io);
    let envelope = conn.run_str(&Call::Stmt { sql: SELECT, params: None, begin: true, many: false, defer: false, known: 0 });
    assert_eq!(envelope, SELECT_ENVELOPE);
    // `BEGIN` is an unsynced Parse / Bind / Execute in front of the statement: the statement's own
    // Sync carries it, so it costs no round trip of its own and no `Q` goes out
    assert!(
        conn.server.messages.iter().any(|(t, b)| *t == b'P' && b == b"\0BEGIN\0\0\0"),
        "{}",
        conn.server.tags()
    );
    assert_eq!(conn.server.tags(), "PBEPDSBES", "BEGIN rides in the statement's flight");
    let mut conn = Conn::open(select_server(), Mode::Io);
    conn.run(&Call::stmt(SELECT, None));
    assert!(!conn.server.tags().contains('Q'), "no BEGIN without the flag");

    // bit 2: a large result is deferred, a small one is not
    for (rows, deferred) in [(999, false), (1000, true)] {
        let mut conn = Conn::open(numbers_server(rows), Mode::Io);
        let status = conn.dispatch(&Call::Stmt { sql: "select n from t", params: None, begin: false, many: false, defer: true, known: 0 });
        let mut out = conn.grab_out(status);
        let mut last = 0;
        while last & ST_RESULT == 0 {
            let reply = conn.server.respond(&out);
            last = conn.feed(&reply);
            out = conn.grab_out(last);
        }
        assert_eq!(last & ST_DEFERRED != 0, deferred, "{rows} rows");
        if deferred {
            assert_eq!(conn.io[2], "{\"deferred\":true}".len());
            assert_ne!(conn.io[3], 0, "the marker is pointed to, never copied");
            let marker = unsafe { std::slice::from_raw_parts(conn.io[3] as *const u8, conn.io[2]) };
            assert_eq!(marker, b"{\"deferred\":true}");
            let mut len = 0usize;
            let ptr = unsafe { ffi_conn_finish(conn.h, &mut len) };
            let full = json_of(unsafe { std::slice::from_raw_parts(ptr, len) });
            assert_eq!(full["rows"].as_array().unwrap().len(), rows);
            assert_eq!(full["rows"][999], json!([999]));
            assert_eq!(full["rows_affected"], json!(rows));
        } else {
            let full = json_of(&conn.buf[..conn.io[2]]);
            assert_eq!(full["rows"].as_array().unwrap().len(), rows);
        }
    }
    // without the flag nothing is deferred however large
    let mut conn = Conn::open(numbers_server(5000), Mode::Io);
    let full = json_of(&conn.run(&Call::stmt("select n from t", None)));
    assert_eq!(full["rows"].as_array().unwrap().len(), 5000);
}

#[test]
fn a_deferred_result_is_the_same_as_the_undeferred_one_through_every_entry() {
    let mut plain = Conn::open(numbers_server(1200), Mode::Plain);
    let direct = plain.run(&Call::stmt("select n from t", None));
    for mode in [Mode::Plain, Mode::Io] {
        let mut conn = Conn::open(numbers_server(1200), mode);
        let deferred = conn.run(&Call::Stmt { sql: "select n from t", params: None, begin: false, many: false, defer: true, known: 0 });
        assert_eq!(deferred, direct, "{mode:?}");
    }
}

#[test]
fn server_errors_and_refused_calls_are_envelopes_in_io_too() {
    let mut server = FakeServer::new();
    server.script("select 1/0", &[], &[("x", oid::INT4)], vec![error_of("22012", "division by zero")]);
    let mut conn = Conn::open(server, Mode::Io);
    let envelope = json_of(&conn.run(&Call::stmt("select 1/0", None)));
    assert_eq!(envelope["error"]["sqlstate"], "22012");
    assert!(envelope["error"]["message"].as_str().unwrap().contains("division by zero"));

    // bad UTF-8 in the SQL: reported at once, nothing to write
    let bad = std::ffi::CString::new(vec![b's', 0xff]).unwrap();
    let status = unsafe { ffi_conn_submit_io(conn.h, bad.as_ptr() as *const u8, std::ptr::null(), 0, -1, conn.io.as_mut_ptr()) };
    assert_eq!(status & (ST_RESULT | ST_OUT), ST_RESULT);
    let message = json_of(&conn.buf[..conn.io[2]]);
    assert_eq!(message["error"]["message"], "sql is not valid UTF-8");

    // a second statement while one is in flight is refused, the first goes on
    let mut conn = Conn::open(select_server(), Mode::Io);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    let out = conn.grab_out(status);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let refused = json_of(&conn.buf[..conn.io[2]]);
    assert!(refused["error"]["message"].as_str().unwrap().contains("already in flight"));
    let mut out = out;
    let mut result = None;
    while result.is_none() {
        let reply = conn.server.respond(&out);
        let status = conn.feed(&reply);
        out = conn.grab_out(status);
        result = conn.grab_result(status);
    }
    assert_eq!(result.unwrap(), SELECT_ENVELOPE.as_bytes());
}

#[test]
fn eof_in_the_middle_of_a_statement_is_reported_by_the_next_combined_call() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    assert_eq!(status & ST_OUT, ST_OUT);
    let status = conn.eof();
    assert_eq!(status & (ST_RESULT | ST_FAILED), ST_RESULT | ST_FAILED);
    // the combined call that follows (the driver's next callback) carries the envelope
    let status = conn.feed(&[]);
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let envelope = json_of(&conn.buf[..conn.io[2]]);
    assert_eq!(envelope["error"]["message"], "connection closed");
    // and a statement submitted afterwards fails at once with nothing to write
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    assert_eq!(status & (ST_RESULT | ST_FAILED), ST_RESULT | ST_FAILED);
    assert_eq!(status & ST_OUT, 0);
    assert_eq!(json_of(&conn.buf[..conn.io[2]])["error"]["message"], "connection closed");
}

// -- what the pointers handed back stay valid across -----------------------------------------------

#[test]
fn unsent_bytes_stay_valid_until_the_next_call_that_hands_out_bytes() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    assert_eq!(status & ST_OUT, ST_OUT);
    let (ptr, len) = (conn.io[0] as *const u8, conn.io[1]);
    let copy = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();

    // calls that touch neither the out buffer nor the result: the driver's housekeeping
    let target = unsafe { ffi_conn_target(conn.h) };
    assert!(!target.is_null());
    unsafe { ffi_free_string(target) };
    assert!(unsafe { ffi_conn_failure(conn.h) }.is_null());
    assert!(unsafe { ffi_conn_take_notices(conn.h) }.is_null());
    unsafe { ffi_conn_terminate(conn.h) };
    assert_eq!(unsafe { std::slice::from_raw_parts(ptr, len) }, &copy[..], "bytes changed under a held view");
    // a feed with nothing to write does not move them either
    let status = conn.feed(&be::notice("n"));
    assert_eq!(status & ST_OUT, ST_OUT, "the terminate message is waiting");
    assert_eq!(conn.io[1], 1 + 4, "an X message");
}

#[test]
fn the_pointed_to_envelope_stays_valid_until_the_next_result() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    conn.set_capacity(0);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    let mut out = conn.grab_out(status);
    let mut status;
    loop {
        let reply = conn.server.respond(&out);
        status = conn.feed(&reply);
        if status & ST_RESULT != 0 {
            break;
        }
        out = conn.grab_out(status);
    }
    let (ptr, len) = (conn.io[3] as *const u8, conn.io[2]);
    assert!(!ptr.is_null());
    let copy = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    assert_eq!(copy, SELECT_ENVELOPE.as_bytes());
    // calls the driver makes while an awaiter still holds the view
    conn.feed(&be::notice("later"));
    conn.feed(&be::parameter_status("TimeZone", "UTC"));
    unsafe { ffi_conn_terminate(conn.h) };
    let mut out_len = 0usize;
    unsafe { ffi_conn_out(conn.h, &mut out_len) };
    assert_eq!(unsafe { std::slice::from_raw_parts(ptr, len) }, &copy[..]);
}

#[test]
fn bytes_for_the_socket_do_not_alias_the_envelope() {
    // a feed that completes a statement AND has bytes to write: the two views are separate memory
    let mut conn = Conn::open(select_server(), Mode::Io);
    conn.set_capacity(0);
    let status = conn.dispatch(&Call::stmt(SELECT, None));
    let out = conn.grab_out(status);
    let mut reply = conn.server.respond(&out);
    let status = conn.feed(&reply);
    let out = conn.grab_out(status);
    reply = conn.server.respond(&out);
    let mut last = conn.feed(&reply);
    assert_eq!(last & ST_RESULT, ST_RESULT);
    unsafe { ffi_conn_terminate(conn.h) };
    last = conn.feed(&[]);
    assert_eq!(last & ST_OUT, ST_OUT);
    assert_eq!(unsafe { std::slice::from_raw_parts(conn.io[0] as *const u8, conn.io[1]) }[0], b'X');
}

#[test]
fn feed_io_keeps_working_while_a_deferred_render_runs_on_a_worker_thread() {
    struct Handle(*mut FfiConn);
    unsafe impl Send for Handle {}

    let mut conn = Conn::open(numbers_server(1500), Mode::Io);
    let status = conn.dispatch(&Call::Stmt { sql: "select n from t", params: None, begin: false, many: false, defer: true, known: 0 });
    let mut out = conn.grab_out(status);
    let mut status;
    loop {
        let reply = conn.server.respond(&out);
        status = conn.feed(&reply);
        out = conn.grab_out(status);
        if status & ST_RESULT != 0 {
            break;
        }
    }
    assert_eq!(status & ST_DEFERRED, ST_DEFERRED);
    let worker = Handle(conn.h);
    let render = std::thread::spawn(move || {
        let worker = worker;
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_finish(worker.0, &mut len) };
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    });
    // the event loop keeps delivering what the socket reads while the worker renders
    for i in 0..300 {
        let status = conn.feed(&be::notice(&format!("n{i}")));
        assert_eq!(status & (ST_RESULT | ST_FAILED), 0);
    }
    let rendered = json_of(&render.join().unwrap());
    assert_eq!(rendered["rows"].as_array().unwrap().len(), 1500);
}

// -- edge arguments of ffi_conn_feed_io ------------------------------------------------------------------

#[test]
fn feed_io_with_a_null_pointer_and_no_bytes_is_a_no_op() {
    probe("feed_io_with_a_null_pointer_and_no_bytes_is_a_no_op", || {
        let h = open_handle();
        let mut io = [0usize; 8];
        let status = unsafe { ffi_conn_feed_io(h, std::ptr::null(), 0, -1, io.as_mut_ptr()) };
        assert_ne!(status & ST_READY, 0);
        assert_eq!(status & (ST_FAILED | ST_RESULT | ST_OUT), 0);
        unsafe { ffi_conn_free(h) };
    });
}

#[test]
fn feed_io_with_a_negative_length_is_refused_not_read() {
    probe("feed_io_with_a_negative_length_is_refused_not_read", || {
        let h = open_handle();
        let mut io = [0usize; 8];
        let byte = [0u8; 1];
        let status = unsafe { ffi_conn_feed_io(h, byte.as_ptr(), -1, -1, io.as_mut_ptr()) };
        assert_eq!(io[1..4], [0, 0, 0]);
        assert_eq!(status & (ST_RESULT | ST_OUT), 0, "no bytes were consumed, so nothing happened");
        assert_ne!(status & ST_READY, 0, "the connection is as it was");
        unsafe { ffi_conn_free(h) };
    });
}

// -- a real socket ------------------------------------------------------------------------------------

fn socket_pair() -> (i32, i32) {
    let mut fds = [0i32; 2];
    assert_eq!(unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) }, 0);
    (fds[0], fds[1])
}

fn set_send_buffer(fd: i32, bytes: i32) {
    let rc = unsafe { libc::setsockopt(fd, libc::SOL_SOCKET, libc::SO_SNDBUF, &bytes as *const i32 as *const libc::c_void, 4) };
    assert_eq!(rc, 0);
}

fn read_available(fd: i32) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = unsafe { libc::recv(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), libc::MSG_DONTWAIT) };
        if n <= 0 {
            return out;
        }
        out.extend_from_slice(&buf[..n as usize]);
    }
}

fn send_all(fd: i32, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        let n = unsafe { libc::send(fd, bytes.as_ptr() as *const libc::c_void, bytes.len(), libc::MSG_NOSIGNAL) };
        assert!(n > 0, "send failed: {}", std::io::Error::last_os_error());
        bytes = &bytes[n as usize..];
    }
}

fn big_sql(bytes: usize) -> String {
    format!("select 1 as a, 'x' as b /* {} */", "q".repeat(bytes))
}

fn big_server(sql: &str) -> FakeServer {
    let mut server = FakeServer::new();
    server.query(sql, &[("a", oid::INT4), ("b", oid::TEXT)], &[vec![some(enc::i4(1)), some(enc::text("x"))]]);
    server
}

/// The request a statement makes, as a plain connection reports it.
fn reference_request(sql: &str) -> Vec<u8> {
    let mut plain = Conn::open(big_server(sql), Mode::Plain);
    let status = plain.dispatch(&Call::stmt(sql, None));
    plain.grab_out(status)
}

#[test]
fn a_request_that_fits_the_socket_is_written_whole() {
    let (a, b) = socket_pair();
    let reference = reference_request(SELECT);
    let mut conn = Conn::open(select_server(), Mode::Io);
    let sql = c(SELECT);
    let status = unsafe { ffi_conn_submit_io(conn.h, sql.as_ptr() as *const u8, std::ptr::null(), 0, a, conn.io.as_mut_ptr()) };
    assert_eq!(status & ST_OUT, 0, "everything was written");
    assert_eq!(conn.io[1], 0, "ST_OUT is set exactly when io[1] is not zero");
    assert_eq!(read_available(b), reference);
    unsafe { libc::close(a) };
    unsafe { libc::close(b) };
}

#[test]
fn a_partial_write_hands_back_exactly_the_unwritten_tail() {
    let sql = big_sql(1_000_000);
    let reference = reference_request(&sql);
    assert!(reference.len() > 1_000_000);
    let (a, b) = socket_pair();
    set_send_buffer(a, 1024);
    let mut conn = Conn::open(big_server(&sql), Mode::Io);
    let sql_c = c(&sql);
    let status = unsafe { ffi_conn_submit_io(conn.h, sql_c.as_ptr() as *const u8, std::ptr::null(), 0, a, conn.io.as_mut_ptr()) };
    assert_eq!(status & ST_OUT, ST_OUT, "a 1 MB request cannot fit a 1 KB socket buffer");
    assert_ne!(conn.io[1], 0);
    let written = read_available(b);
    assert!(!written.is_empty() && written.len() < reference.len(), "{} of {}", written.len(), reference.len());
    assert_eq!(written, &reference[..written.len()], "what reached the socket is the head of the request");
    let tail = unsafe { std::slice::from_raw_parts(conn.io[0] as *const u8, conn.io[1]) };
    assert_eq!(tail.len(), reference.len() - written.len(), "no byte lost or written twice");
    assert_eq!(tail, &reference[written.len()..]);
    unsafe { libc::close(a) };
    unsafe { libc::close(b) };
}

/// A "server" thread's view of the socket: everything the engine wrote, in order.
struct Peer {
    received: Arc<Mutex<Vec<u8>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Peer {
    fn spawn(fd: i32) -> Peer {
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let thread = std::thread::spawn(move || {
            let mut buf = vec![0u8; 1 << 15];
            loop {
                let n = unsafe { libc::recv(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len(), 0) };
                if n <= 0 {
                    return;
                }
                sink.lock().unwrap().extend_from_slice(&buf[..n as usize]);
            }
        });
        Peer { received, thread: Some(thread) }
    }

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.received.lock().unwrap())
    }
}

#[test]
fn a_statement_through_a_small_socket_buffer_reaches_the_server_byte_for_byte() {
    for io_mode_pieces in [0usize, 4096] {
        let sql = big_sql(300_000);
        let (a, b) = socket_pair();
        set_send_buffer(a, 1024);
        // the peer is started below, after the first submit
        let mut conn = Conn::open(big_server(&sql), Mode::Io);
        conn.chunk = io_mode_pieces;
        let mut reference = Conn::open(big_server(&sql), Mode::Plain);
        let want = reference.run_str(&Call::stmt(&sql, None));

        let sql_c = c(&sql);
        let write_unsent = |conn: &Conn, status: i32| {
            // the caller writes what the engine could not, before its next call: the bytes die with it
            if status & ST_OUT != 0 {
                let tail = unsafe { std::slice::from_raw_parts(conn.io[0] as *const u8, conn.io[1]) }.to_vec();
                send_all(a, &tail);
            }
        };
        let status = unsafe { ffi_conn_submit_io(conn.h, sql_c.as_ptr() as *const u8, std::ptr::null(), 0, a, conn.io.as_mut_ptr()) };
        // Nothing reads the other end yet: a unix socket queues the bytes against the sender's own buffer,
        // so 300 KB cannot fit 1 KB and the engine MUST hand a tail back. (With a reader already running,
        // a fast machine drained the socket during the call and this assertion raced.)
        assert_eq!(status & ST_OUT, ST_OUT, "a request this large does not fit a 1 KB socket buffer");
        let peer = Peer::spawn(b);
        write_unsent(&conn, status);
        let mut result: Option<Vec<u8>> = conn.grab_result(status);
        let deadline = Instant::now() + Duration::from_secs(30);
        while result.is_none() {
            assert!(Instant::now() < deadline, "the conversation stalled");
            let reply = conn.server.respond(&peer.take());
            if reply.is_empty() {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            let step = if io_mode_pieces == 0 { reply.len() } else { io_mode_pieces };
            for piece in reply.chunks(step) {
                let status = unsafe { ffi_conn_feed_io(conn.h, piece.as_ptr(), piece.len() as i32, a, conn.io.as_mut_ptr()) };
                write_unsent(&conn, status);
                if let Some(r) = conn.grab_result(status) {
                    result = Some(r);
                }
            }
        }
        assert_eq!(String::from_utf8(result.unwrap()).unwrap(), want);
        assert_eq!(conn.server.messages, reference.server.messages, "the server saw other bytes than a plain connection sends");
        unsafe { libc::shutdown(a, libc::SHUT_RDWR) };
        let mut peer = peer;
        peer.thread.take().unwrap().join().unwrap();
        unsafe { libc::close(a) };
        unsafe { libc::close(b) };
    }
}

#[test]
fn an_unusable_descriptor_hands_everything_back_and_does_not_kill_the_process() {
    let reference = reference_request(SELECT);
    let (a, b) = socket_pair();
    unsafe { libc::close(b) }; // the peer is gone: send() fails with EPIPE (and would raise SIGPIPE without MSG_NOSIGNAL)
    let mut pipe = [0i32; 2];
    assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
    let file = std::fs::File::open("/dev/null").unwrap();
    for (what, fd) in [("peer closed", a), ("closed descriptor", 987_654), ("a pipe", pipe[1]), ("a file", file.as_raw_fd())] {
        let mut conn = Conn::open(select_server(), Mode::Io);
        let sql = c(SELECT);
        let status = unsafe { ffi_conn_submit_io(conn.h, sql.as_ptr() as *const u8, std::ptr::null(), 0, fd, conn.io.as_mut_ptr()) };
        assert_eq!(status & ST_OUT, ST_OUT, "{what}");
        assert_eq!(conn.grab_out(status), reference, "{what}");
    }
    for fd in [-1, -5, i32::MIN] {
        let mut conn = Conn::open(select_server(), Mode::Io);
        let sql = c(SELECT);
        let status = unsafe { ffi_conn_submit_io(conn.h, sql.as_ptr() as *const u8, std::ptr::null(), 0, fd, conn.io.as_mut_ptr()) };
        assert_eq!(conn.grab_out(status), reference, "fd {fd}");
    }
    unsafe { libc::close(a) };
    unsafe { libc::close(pipe[0]) };
    unsafe { libc::close(pipe[1]) };
}

#[test]
fn the_write_path_is_the_same_for_every_combined_entry() {
    let payload = json!([[SELECT, null], [SELECT, null]]).to_string();
    let payload_c = c(&payload);
    let spec = c(r#"{"nodes":[{"keys":["a","b"],"own":[],"kind":0,"rels":[]}]}"#);
    let sql = c(SELECT);
    type Submit<'a> = Box<dyn Fn(*mut FfiConn, i32, *mut usize) -> i32 + 'a>;
    let entries: Vec<(&str, Submit)> = vec![
        ("submit_io", Box::new(|h, fd, io| unsafe { ffi_conn_submit_io(h, sql.as_ptr() as *const u8, std::ptr::null(), 0, fd, io) })),
        ("json_io", Box::new(|h, fd, io| unsafe { ffi_conn_submit_json_io(h, sql.as_ptr() as *const u8, std::ptr::null(), 0, spec.as_ptr() as *const u8, fd, io) })),
        ("pipeline_io", Box::new(|h, fd, io| unsafe { ffi_conn_submit_pipeline_io(h, payload_c.as_ptr() as *const u8, 0, fd, io) })),
        ("independent_io", Box::new(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload_c.as_ptr() as *const u8, fd, io) })),
    ];
    for (name, submit) in &entries {
        let (a, b) = socket_pair();
        let mut conn = Conn::open(select_server(), Mode::Io);
        let status = submit(conn.h, -1, conn.io.as_mut_ptr());
        let unsent = conn.grab_out(status);
        let mut other = Conn::open(select_server(), Mode::Io);
        let status = submit(other.h, a, other.io.as_mut_ptr());
        assert_eq!(status & ST_OUT, 0, "{name}");
        assert_eq!(read_available(b), unsent, "{name}: what the socket got is what fd < 0 hands back");
        unsafe { libc::close(a) };
        unsafe { libc::close(b) };
    }
}

// -- the columns signature -------------------------------------------------------------------------------------

fn sig_of(envelope: &Value) -> u64 {
    envelope["sig"].as_u64().unwrap_or_else(|| panic!("no sig in {envelope}"))
}

fn two_columns(a: (&str, u32), b: (&str, u32)) -> FakeServer {
    let mut server = FakeServer::new();
    server.query("select cols", &[a, b], &[vec![some(vec![]), some(vec![])]]);
    server
}

fn envelope_with(columns: [(&str, u32); 2], known: u64) -> Vec<u8> {
    let mut conn = Conn::open(two_columns(columns[0], columns[1]), Mode::Io);
    conn.run(&Call::known("select cols", known))
}

#[test]
fn without_a_known_signature_the_envelope_has_no_sig_and_names_its_columns() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    assert_eq!(conn.run_str(&Call::known(SELECT, 0)), SELECT_ENVELOPE);
    // the separate entry never asks for one
    let mut conn = Conn::open(select_server(), Mode::Plain);
    assert_eq!(conn.run_str(&Call::known(SELECT, 0)), SELECT_ENVELOPE);
}

#[test]
fn a_nonzero_unknown_signature_gets_the_signature_and_the_full_columns() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    let first = json_of(&conn.run(&Call::known(SELECT, 1)));
    let sig = sig_of(&first);
    assert!((2..1u64 << 62).contains(&sig), "{sig}");
    assert_eq!(first["columns"], json!([{"name": "a", "oid": 23}, {"name": "b", "oid": 25}]));
    assert_eq!(first["rows"], json!([[1, "x"]]));
    assert_eq!(first["rows_affected"], 1);
    let raw = String::from_utf8(conn.run(&Call::known(SELECT, 1))).unwrap();
    assert!(raw.starts_with(&format!("{{\"sig\":{sig},\"columns\":[")), "{raw}");

    // a wrong signature (one off) is no better than none
    let wrong = conn.run_str(&Call::known(SELECT, sig + 1));
    assert!(wrong.starts_with(&format!("{{\"sig\":{sig},\"columns\":[")), "{wrong}");
}

#[test]
fn the_matching_signature_leaves_the_columns_out() {
    let mut conn = Conn::open(select_server(), Mode::Io);
    let sig = sig_of(&json_of(&conn.run(&Call::known(SELECT, 1))));
    let raw = conn.run_str(&Call::known(SELECT, sig));
    assert_eq!(raw, format!("{{\"sig\":{sig},\"rows\":[[1,\"x\"]],\"rows_affected\":1}}"));
    json_of(raw.as_bytes());
    // the same on another connection: a signature names the columns, not the connection
    let mut other = Conn::open(select_server(), Mode::Io);
    assert_eq!(other.run_str(&Call::known(SELECT, sig)), raw);
    // and with the reply cut into single bytes
    let mut other = Conn::open(select_server(), Mode::Io);
    other.chunk = 1;
    assert_eq!(other.run_str(&Call::known(SELECT, sig)), raw);
}

#[test]
fn a_statement_with_no_columns_has_no_signature() {
    for known in [0, 1, 12345, u64::MAX] {
        let mut conn = Conn::open(server_clone_insert(), Mode::Io);
        let raw = conn.run_str(&Call::known("insert into t values (1)", known));
        assert_eq!(raw, r#"{"columns":[],"rows":[],"rows_affected":1}"#, "known {known}");
    }
}

fn server_clone_insert() -> FakeServer {
    let mut server = FakeServer::new();
    server.script("insert into t values (1)", &[], &[], vec![Outcome::Rows { rows: vec![], tag: "INSERT 0 1".into() }]);
    server
}

#[test]
fn the_signature_changes_with_a_column_name_a_type_oid_or_the_order() {
    let base = [("id", oid::INT4), ("name", oid::TEXT)];
    let sig = |columns: [(&str, u32); 2]| sig_of(&json_of(&envelope_with(columns, 1)));
    let reference = sig(base);
    assert_eq!(sig(base), reference, "deterministic");
    assert_ne!(sig([("id", oid::INT4), ("nam", oid::TEXT)]), reference, "a name");
    assert_ne!(sig([("ID", oid::INT4), ("name", oid::TEXT)]), reference, "a name's case");
    assert_ne!(sig([("id", oid::INT8), ("name", oid::TEXT)]), reference, "a type OID");
    assert_ne!(sig([("id", oid::INT4), ("name", oid::VARCHAR)]), reference, "another type OID");
    assert_ne!(sig([("name", oid::TEXT), ("id", oid::INT4)]), reference, "the order");
    // the boundary between names is part of the signature
    assert_ne!(sig([("ab", oid::TEXT), ("c", oid::TEXT)]), sig([("a", oid::TEXT), ("bc", oid::TEXT)]));
    // the signature of one statement's columns does not match another's: the full columns come back
    let other = envelope_with([("id", oid::INT8), ("name", oid::TEXT)], reference);
    let other = json_of(&other);
    assert_ne!(sig_of(&other), reference);
    assert!(other.get("columns").is_some());
    // rows do not matter, columns do
    let same = json_of(&envelope_with(base, reference));
    assert_eq!(sig_of(&same), reference);
    assert!(same.get("columns").is_none());
}

#[test]
fn signatures_stay_in_two_to_two_to_the_sixty_two() {
    let mut seen = std::collections::HashSet::new();
    let mut rng = common::Rng(0x516_516);
    for i in 0..300 {
        let name_a: String = (0..rng.below(12)).map(|_| (b'a' + rng.below(26) as u8) as char).collect();
        let name_b: String = format!("c{i}{}", (0..rng.below(5)).map(|_| 'é').collect::<String>());
        let types = [oid::INT4, oid::INT8, oid::TEXT, oid::BOOL, oid::UUID, oid::NUMERIC, oid::FLOAT8, oid::JSONB];
        let columns = [(name_a.as_str(), types[rng.below(types.len())]), (name_b.as_str(), types[rng.below(types.len())])];
        let sig = sig_of(&json_of(&envelope_with(columns, 1)));
        assert!((2..1u64 << 62).contains(&sig), "{columns:?}: {sig}");
        seen.insert(sig);
    }
    assert!(seen.len() >= 290, "{} distinct signatures of 300 different column lists", seen.len());
}

#[test]
fn a_pipeline_item_may_carry_its_own_known_signature() {
    fn two_statements() -> FakeServer {
        let mut server = select_server();
        server.query("select 2 as c", &[("c", oid::INT8)], &[vec![some(enc::i8(2))]]);
        server
    }
    for (mode, independent) in [(Mode::Plain, false), (Mode::Io, false), (Mode::Io, true), (Mode::Plain, true)] {
        let mut conn = Conn::open(two_statements(), mode);
        let mut run = |payload: &Value| {
            let payload = payload.to_string();
            let call = if independent { Call::independent(&payload) } else { Call::pipeline(&payload) };
            json_of(&conn.run(&call))
        };
        let first = run(&json!([[SELECT, null, 1], ["select 2 as c", null, null]]));
        let sig = sig_of(&first["results"][0]);
        assert!(first["results"][0].get("columns").is_some());
        assert!(first["results"][1].get("sig").is_none(), "a null known asks for nothing");
        assert!(first["results"][1].get("columns").is_some());
        // item 0 knows its columns now; item 1 gets its signature
        let second = run(&json!([[SELECT, null, sig], ["select 2 as c", null, 1]]));
        assert_eq!(second["results"][0], json!({"sig": sig, "rows": [[1, "x"]], "rows_affected": 1}), "{mode:?} {independent}");
        assert!(second["results"][1].get("sig").is_some());
        // a two-element item has no signature at all
        let third = run(&json!([[SELECT, null]]));
        assert!(third["results"][0].get("sig").is_none());
    }
}

#[test]
fn a_known_signature_survives_deferral() {
    let mut conn = Conn::open(numbers_server(1500), Mode::Io);
    let sig = sig_of(&json_of(&conn.run(&Call::known("select n from t", 1))));
    let deferred = conn.run_str(&Call::Stmt { sql: "select n from t", params: None, begin: false, many: false, defer: true, known: sig });
    assert!(deferred.starts_with(&format!("{{\"sig\":{sig},\"rows\":[[0],[1],")), "{}", &deferred[..60]);
    assert_eq!(json_of(deferred.as_bytes())["rows"].as_array().unwrap().len(), 1500);
}

#[test]
fn json_entries_ignore_io6() {
    let spec = r#"{"nodes":[{"keys":["a","b"],"own":[],"kind":0,"rels":[]}]}"#;
    let mut clean = Conn::open(select_server(), Mode::Io);
    let want = clean.run(&Call::json(SELECT, spec));
    assert_eq!(want, br#"[{"a":1,"b":"x"}]"#);
    let mut dirty = Conn::open(select_server(), Mode::Io);
    dirty.io[6] = 12345;
    assert_eq!(dirty.run(&Call::json(SELECT, spec)), want);
}

// -- the same against a server ------------------------------------------------------------------------------

struct IoPump {
    h: *mut FfiConn,
    stream: TcpStream,
    io: Box<[usize; 8]>,
    buf: Vec<u8>,
    read_buf: Vec<u8>,
}

impl Drop for IoPump {
    fn drop(&mut self) {
        unsafe { ffi_conn_free(self.h) };
    }
}

impl IoPump {
    fn open(dsn: &str) -> IoPump {
        let dsn_c = c(dsn);
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_open(dsn_c.as_ptr() as *const u8, std::ptr::null(), &mut err) };
        assert!(!h.is_null());
        let target = unsafe { ffi_conn_target(h) };
        let target: Value = serde_json::from_str(unsafe { std::ffi::CStr::from_ptr(target as *const _) }.to_str().unwrap()).unwrap();
        let host = target["targets"][0]["host"].as_str().unwrap().to_string();
        let port = target["targets"][0]["port"].as_u64().unwrap() as u16;
        let stream = TcpStream::connect((host.as_str(), port)).unwrap();
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        let mut buf = vec![0u8; 1 << 16];
        let mut io = Box::new([0usize; 8]);
        io[4] = buf.as_mut_ptr() as usize;
        io[5] = buf.len();
        let mut p = IoPump { h, stream, io, buf, read_buf: vec![0; 65536] };
        let mut status = unsafe { ffi_conn_feed(h, [].as_ptr(), 0) };
        let mut len = 0usize;
        loop {
            let out = unsafe { ffi_conn_out(h, &mut len) };
            if !out.is_null() {
                p.stream.write_all(unsafe { std::slice::from_raw_parts(out, len) }).unwrap();
            }
            if status & (ST_READY | ST_FAILED) != 0 {
                break;
            }
            let n = p.stream.read(&mut p.read_buf).unwrap();
            assert!(n > 0, "the server closed the connection during startup");
            status = unsafe { ffi_conn_feed(h, p.read_buf.as_ptr(), n) };
        }
        assert_ne!(status & ST_READY, 0);
        p
    }

    fn fd(&self) -> i32 {
        self.stream.as_raw_fd()
    }

    fn finish_unsent(&mut self, status: i32) {
        if status & ST_OUT != 0 {
            let tail = unsafe { std::slice::from_raw_parts(self.io[0] as *const u8, self.io[1]) }.to_vec();
            self.stream.write_all(&tail).unwrap();
        }
    }

    fn result_of(&mut self, status: i32) -> Option<Vec<u8>> {
        if status & ST_RESULT == 0 {
            return None;
        }
        let (len, ptr) = (self.io[2], self.io[3]);
        let bytes = if ptr == 0 { self.buf[..len].to_vec() } else { unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }.to_vec() };
        if bytes == b"{\"deferred\":true}" {
            let mut l = 0usize;
            let p = unsafe { ffi_conn_finish(self.h, &mut l) };
            return Some(unsafe { std::slice::from_raw_parts(p, l) }.to_vec());
        }
        Some(bytes)
    }

    /// Submit with `submit` (given the handle, the socket and `io`) and pump until the result.
    fn run(&mut self, submit: impl FnOnce(*mut FfiConn, i32, *mut usize) -> i32) -> Vec<u8> {
        let fd = self.fd();
        let mut status = submit(self.h, fd, self.io.as_mut_ptr());
        loop {
            self.finish_unsent(status);
            if let Some(r) = self.result_of(status) {
                return r;
            }
            assert_eq!(status & ST_FAILED, 0, "the connection failed");
            let n = self.stream.read(&mut self.read_buf).expect("the server answers");
            assert!(n > 0, "the server closed the connection");
            status = unsafe { ffi_conn_feed_io(self.h, self.read_buf.as_ptr(), n as i32, fd, self.io.as_mut_ptr()) };
        }
    }

    fn stmt(&mut self, sql: &str, params: Option<&str>, flags: i32, known: u64) -> Value {
        let sql = c(sql);
        let params = params.map(c);
        self.io[6] = known as usize;
        let bytes = self.run(|h, fd, io| unsafe {
            ffi_conn_submit_io(h, sql.as_ptr() as *const u8, params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8), flags, fd, io)
        });
        json_of(&bytes)
    }
}

#[test]
fn a_real_socket_carries_statements_pipelines_and_flights_through_the_combined_entries() {
    let dsn = need_db!();
    let mut p = IoPump::open(&dsn);
    let v = p.stmt("select $1::int4 as a, $2::text as b", Some(r#"[7, "hi"]"#), 0, 0);
    assert_eq!(v, json!({"columns": [{"name": "a", "oid": 23}, {"name": "b", "oid": 25}], "rows": [[7, "hi"]], "rows_affected": 1}));
    p.stmt("create temp table pgf_orm_eng_io(a int4, b text)", None, 0, 0);
    // begin + many in one call
    let v = p.stmt("insert into pgf_orm_eng_io(a, b) values ($1, $2)", Some(r#"[[1,2,3],["x","y","z"]]"#), 0b11, 0);
    assert_eq!(v["rows_affected"], 3, "{v}");
    let v = p.stmt("rollback", None, 0, 0);
    assert!(v.get("error").is_none(), "{v}");
    let v = p.stmt("select count(*)::int4 from pgf_orm_eng_io", None, 0, 0);
    assert_eq!(v["rows"], json!([[0]]), "the BEGIN of the call opened a transaction and the rollback undid the insert");

    // the signature protocol against real column metadata
    let v = p.stmt("select 1::int4 as x", None, 0, 1);
    let sig = sig_of(&v);
    let v = p.stmt("select 2::int4 as x", None, 0, sig);
    assert_eq!(v, json!({"sig": sig, "rows": [[2]], "rows_affected": 1}));
    p.stmt("create temp table pgf_orm_eng_sig(a int4)", None, 0, 0);
    p.stmt("insert into pgf_orm_eng_sig values (5)", None, 0, 0);
    let v = p.stmt("select * from pgf_orm_eng_sig", None, 0, 1);
    let int4_sig = sig_of(&v);
    p.stmt("alter table pgf_orm_eng_sig alter a type int8", None, 0, 0);
    let v = p.stmt("select * from pgf_orm_eng_sig", None, 0, int4_sig);
    assert_ne!(sig_of(&v), int4_sig, "the column's type changed under the same SQL");
    assert_eq!(v["columns"], json!([{"name": "a", "oid": 20}]));
    assert_eq!(v["rows"], json!([[5]]));

    // pipeline and independent flights
    let payload = c(&json!([["select 1::int4", null], ["select 2::int4", null]]).to_string());
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_pipeline_io(h, payload.as_ptr() as *const u8, 0, fd, io) }));
    assert_eq!(v["results"][1]["rows"], json!([[2]]));
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
    assert_eq!(v["results"][0]["rows"], json!([[1]]));
    assert_eq!(v["results"][1]["rows"], json!([[2]]));
}

#[test]
fn a_real_socket_large_result_and_defer() {
    let dsn = need_db!();
    let mut p = IoPump::open(&dsn);
    let v = p.stmt("select g::int4, md5(g::text) from generate_series(1, 20000) g", None, 0, 0);
    assert_eq!(v["rows"].as_array().unwrap().len(), 20000);
    let d = p.stmt("select g::int4, md5(g::text) from generate_series(1, 20000) g", None, 0b100, 0);
    assert_eq!(d, v, "the deferred render equals the direct one");
}

#[test]
fn independent_statements_commit_alone_and_a_failure_skips_nothing() {
    let dsn = need_db!();
    let mut p = IoPump::open(&dsn);
    p.stmt("create temp table pgf_orm_eng_ind(i int4 primary key)", None, 0, 0);
    let payload = c(&json!([
        ["insert into pgf_orm_eng_ind values ($1)", [1]],
        ["insert into pgf_orm_eng_ind values ($1)", [1]],
        ["insert into pgf_orm_eng_ind values ($1)", [2]],
        ["select 1/ $1::int4", [0]],
        ["select count(*)::int4 from pgf_orm_eng_ind", null]
    ])
    .to_string());
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 5, "{v}");
    assert_eq!(results[0]["rows_affected"], 1);
    assert_eq!(results[1]["error"]["sqlstate"], "23505");
    assert_eq!(results[2]["rows_affected"], 1, "the failure of statement 1 skipped nothing: {v}");
    assert_eq!(results[3]["error"]["sqlstate"], "22012");
    assert_eq!(results[4]["rows"], json!([[2]]), "statements 0 and 2 are committed: {v}");
    assert!(v.get("sync_error").is_none());
    assert!(results.iter().all(|r| r["error"]["aborted"] != json!(true)));

    // the same payload as one pipeline: the first error skips the rest and the one Sync rolls the lot back
    p.stmt("truncate pgf_orm_eng_ind", None, 0, 0);
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_pipeline_io(h, payload.as_ptr() as *const u8, 0, fd, io) }));
    let results = v["results"].as_array().unwrap();
    assert_eq!(results[1]["error"]["sqlstate"], "23505");
    assert_eq!(results[2]["error"]["aborted"], true);
    let v = p.stmt("select count(*)::int4 from pgf_orm_eng_ind", None, 0, 0);
    assert_eq!(v["rows"], json!([[0]]), "the pipeline's implicit transaction was rolled back");
}

#[test]
fn independent_refuses_transaction_control_and_ddl_and_unbindable_statements() {
    let dsn = need_db!();
    let mut p = IoPump::open(&dsn);
    for sql in ["begin", "commit", "create table pgf_orm_eng_never(a int)"] {
        let payload = c(&json!([["select 1", null], [sql, null]]).to_string());
        let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
        assert_eq!(v["error"]["sqlstate"], "0A000", "{sql}: {v}");
        assert!(v["error"]["message"].as_str().unwrap().contains("statement 1"), "{v}");
    }
    // text where an int4 is declared is prepared as text and fails at the server, in place: nothing else is touched
    let payload = c(&json!([["select $1::int4", [1]], ["select $1::int4", ["not a number"]], ["select 3", null]]).to_string());
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 3, "{v}");
    assert_eq!(results[0]["rows"], json!([[1]]), "{v}");
    assert_eq!(results[1]["error"]["sqlstate"], "22P02", "{v}");
    assert_eq!(results[2]["rows"], json!([[3]]), "{v}");
    // a parameter that cannot be encoded for its declared type (70000 as an int2): nothing is sent, the
    // statement's index is reported and every other statement is skipped
    let payload = c(&json!([["select $1::int2", [1]], ["select $1::int2", [70000]], ["select 3", null]]).to_string());
    let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 3, "{v}");
    assert!(results[1]["error"]["message"].is_string(), "{v}");
    assert!(results[1]["error"].get("aborted").is_none(), "{v}");
    assert_eq!(results[0]["error"]["aborted"], true, "{v}");
    assert_eq!(results[2]["error"]["aborted"], true, "{v}");
    // and the connection still works
    let v = p.stmt("select 42::int4", None, 0, 0);
    assert_eq!(v["rows"], json!([[42]]));
    let _ = be::ready(b'I');
}

// -- flights of many statements --------------------------------------------------------------------------------------

fn numbered_server(n: usize) -> (FakeServer, String) {
    let mut server = FakeServer::new();
    let mut items = Vec::new();
    for i in 0..n {
        let sql = format!("select {i} as n");
        server.query(&sql, &[("n", oid::INT4)], &[vec![some(enc::i4(i as i32))]]);
        items.push(json!([sql, null]));
    }
    (server, Value::Array(items).to_string())
}

/// Every statement of the flight is new to the connection: they are all prepared first, in one
/// round trip, and then bound and executed. The driver polls the statement again whenever it fed
/// the engine something and never registers a waker, so the preparation must not depend on one.
#[test]
fn a_flight_of_many_distinct_statements_is_prepared_and_run() {
    for n in [1, 2, 29, 30, 31, 32, 64, 100] {
        for independent in [false, true] {
            let (server, payload) = numbered_server(n);
            let mut conn = Conn::open(server, Mode::Io);
            let call = if independent { Call::independent(&payload) } else { Call::pipeline(&payload) };
            let status = conn.dispatch(&call);
            let out = conn.grab_out(status);
            assert!(!out.is_empty());
            let reply = conn.server.respond(&out);
            assert!(!reply.is_empty(), "{n} statements: nothing was prepared");
            let status = conn.feed(&reply);
            assert_eq!(
                status & ST_OUT,
                ST_OUT,
                "{n} statements (independent: {independent}): the {n} Parse/Describe replies arrived but the engine did not send the Bind/Execute of the flight (it sent {})",
                conn.server.tags().chars().filter(|c| *c == 'P').count().to_string() + " Parse(s) so far"
            );
            let result = conn.settle(status);
            let v = json_of(&result);
            let results = v["results"].as_array().unwrap_or_else(|| panic!("{v}"));
            assert_eq!(results.len(), n);
            for (i, r) in results.iter().enumerate() {
                assert_eq!(r["rows"], json!([[i]]), "{n}/{i}");
            }
        }
    }
}

#[test]
fn live_a_flight_of_many_distinct_statements_is_prepared_and_run() {
    let dsn = need_db!();
    let mut p = IoPump::open(&dsn);
    p.stream.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
    for n in [30, 31, 64] {
        let items: Vec<Value> = (0..n).map(|i| json!([format!("select {i}::int4 as n, 'pgf_orm_eng_many_{n}'::text"), null])).collect();
        let payload = c(&Value::Array(items).to_string());
        let v = json_of(&p.run(|h, fd, io| unsafe { ffi_conn_submit_independent_io(h, payload.as_ptr() as *const u8, fd, io) }));
        assert_eq!(v["results"].as_array().unwrap().len(), n);
        assert_eq!(v["results"][n - 1]["rows"][0][0], json!(n - 1));
    }
}
