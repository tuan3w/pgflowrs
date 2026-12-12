//! Socket-free, database-free tests meant for Miri (`cargo +nightly miri test --test miri_scripted`,
//! see verification/README.md); they also run under plain `cargo test`.
//!
//! 1. `sio::Core`/`Client` fed hand-scripted server bytes, whole and one byte at a time.
//! 2. The lifetime contract of the pointers the `ffi_conn_*` functions hand out, driven through
//!    `ffi_conn_open` on an unreachable DSN with scripted replies: what stays valid across which
//!    calls, a render on a worker thread while the loop keeps feeding, and every way of freeing.
mod common;

use std::collections::VecDeque;
use std::ffi::CString;
use std::task::Poll;

use common::backend as be;
use common::*;
use futures_util::StreamExt as _;
use sqlahydrate::sio::{Client, Core, Type};
use sqlahydrate::*;

const ST_RESULT: i32 = 1;
const ST_READY: i32 = 2;
const ST_OUT: i32 = 4;
const ST_FAILED: i32 = 8;

// -- 1: Core / Client ----------------------------------------------------------------------------

fn ready_client() -> Client {
    let client = Client::new(Core::new(&scripted_config("u", Some("pw"))));
    client.core().borrow_mut().take_out();
    client.core().borrow_mut().feed(&be::greeting());
    assert!(client.core().borrow().is_ready());
    client
}

fn feed_in_pieces(client: &Client, data: &[u8], piece: usize) {
    for chunk in data.chunks(piece) {
        client.core().borrow_mut().feed(chunk);
    }
}

#[test]
fn core_scripted_select_whole_and_byte_at_a_time() {
    for piece in [usize::MAX, 1, 7] {
        let client = ready_client();
        let mut prepare = Box::pin(client.prepare("select n, t from x"));
        assert!(poll_once(&mut prepare).is_pending());
        client.core().borrow_mut().take_out();
        let reply = [
            be::parse_complete(),
            be::param_desc(&[]),
            be::row_desc(&[("n", 23), ("t", 25)]),
            be::ready(b'I'),
        ]
        .concat();
        feed_in_pieces(&client, &reply, piece.min(reply.len()));
        let Poll::Ready(Ok(statement)) = poll_once(&mut prepare) else {
            panic!("prepare did not finish")
        };
        assert_eq!(statement.columns().len(), 2);
        assert_eq!(statement.columns()[0].type_(), &Type::INT4);

        let mut query = Box::pin(client.query_raw(&statement, std::iter::empty()));
        let Poll::Ready(Ok(stream)) = poll_once(&mut query) else {
            panic!("query_raw did not start")
        };
        let mut stream = Box::pin(stream);
        assert!(client.core().borrow().has_out());
        client.core().borrow_mut().take_out();
        let reply = [
            be::bind_complete(),
            be::data_row(&[Some(&7i32.to_be_bytes()), Some(b"hello")]),
            be::data_row(&[None, Some(b"")]),
            be::command_complete("SELECT 2"),
            be::ready(b'I'),
        ]
        .concat();
        feed_in_pieces(&client, &reply, piece.min(reply.len()));
        let mut rows = Vec::new();
        loop {
            match poll_once(&mut stream.next()) {
                Poll::Ready(Some(Ok(row))) => rows.push(row),
                Poll::Ready(None) => break,
                other => panic!("unexpected {:?}", other.map(|r| r.map(|r| r.is_ok()))),
            }
        }
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_raw(0), Some(&7i32.to_be_bytes()[..]));
        assert_eq!(rows[0].try_get::<_, i32>(0usize).unwrap(), 7);
        assert_eq!(rows[0].try_get::<_, &str>(1usize).unwrap(), "hello");
        assert_eq!(rows[1].get_raw(0), None);
        assert_eq!(rows[1].get_raw(1), Some(&b""[..]));
        assert!(rows[1].try_get::<_, i32>(0usize).is_err()); // NULL into a non-Option
        assert!(rows[1].try_get::<_, Option<i32>>(2usize).is_err()); // no such column
        assert_eq!(stream.rows_affected(), Some(2));
    }
}

#[test]
fn core_scripted_hostile_bytes_fail_the_connection_and_complete_every_request() {
    let client = ready_client();
    let mut first = Box::pin(client.batch_execute("select 1"));
    let mut second = Box::pin(client.batch_execute("select 2"));
    assert!(poll_once(&mut first).is_pending());
    assert!(poll_once(&mut second).is_pending());
    // a DataRow in the middle of a simple query is ignored, then garbage: a length no server sends
    client.core().borrow_mut().feed(&be::data_row(&[Some(b"x")]));
    client.core().borrow_mut().feed(&[b'D', 0xff, 0xff, 0xff, 0xff, 0, 0]);
    assert!(client.core().borrow().failure().is_some());
    assert!(matches!(poll_once(&mut first), Poll::Ready(Err(_))));
    assert!(matches!(poll_once(&mut second), Poll::Ready(Err(_))));
    // after failure everything is refused and nothing is queued
    let mut third = Box::pin(client.batch_execute("select 3"));
    assert!(matches!(poll_once(&mut third), Poll::Ready(Err(_))));
    assert!(!client.core().borrow().has_out() || client.core().borrow_mut().take_out().len() < 64);
}

#[test]
fn core_scripted_eof_with_abandoned_futures() {
    let client = ready_client();
    {
        let mut abandoned = Box::pin(client.batch_execute("select pg_sleep(9)"));
        assert!(poll_once(&mut abandoned).is_pending());
    } // dropped while its request is in flight
    let mut next = Box::pin(client.batch_execute("select 2"));
    assert!(poll_once(&mut next).is_pending());
    client.core().borrow_mut().on_eof();
    assert!(matches!(poll_once(&mut next), Poll::Ready(Err(e)) if e.is_closed()));
}

// -- 2: the FFI pointers ----------------------------------------------------------------------------------

struct Handle(*mut FfiConn);
// Moved to the render thread the way the Python driver's executor does.
unsafe impl Send for Handle {}

fn open() -> Handle {
    let dsn = CString::new("postgresql://u:pw@127.0.0.1:1/db").unwrap();
    let mut err: *mut u8 = std::ptr::null_mut();
    let handle = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, std::ptr::null(), &mut err) };
    assert!(!handle.is_null() && err.is_null());
    Handle(handle)
}

fn out(h: &Handle) -> Vec<u8> {
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_out(h.0, &mut len) };
    if ptr.is_null() {
        assert_eq!(len, 0);
        return Vec::new();
    }
    unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
}

fn feed(h: &Handle, data: &[u8]) -> i32 {
    unsafe { ffi_conn_feed(h.0, data.as_ptr(), data.len()) }
}

fn submit(h: &Handle, sql: &str, defer: bool) -> i32 {
    let sql = CString::new(sql).unwrap();
    unsafe { ffi_conn_submit(h.0, sql.as_ptr() as *const u8, std::ptr::null(), 0, 0, i32::from(defer)) }
}

/// Connect: write the startup packet, answer with the greeting.
fn connected() -> Handle {
    let h = open();
    assert!(!out(&h).is_empty());
    assert_eq!(feed(&h, &be::greeting()) & ST_READY, ST_READY);
    h
}

/// Answer every request the engine writes: one scripted reply group per Sync it sees.
fn serve(h: &Handle, mut replies: VecDeque<Vec<u8>>, piece: usize) -> i32 {
    let mut status = 0;
    loop {
        let written = out(h);
        if written.is_empty() {
            return status;
        }
        for (tag, _) in split_tagged(&written) {
            if tag == b'S' {
                let Some(reply) = replies.pop_front() else {
                    return status; // the script ends here: the engine waits for more
                };
                for chunk in reply.chunks(piece.min(reply.len()).max(1)) {
                    status = feed(h, chunk);
                }
            }
        }
    }
}

fn select_replies(rows: usize) -> VecDeque<Vec<u8>> {
    let prepare = [be::parse_complete(), be::param_desc(&[]), be::row_desc(&[("n", 23)]), be::ready(b'I')].concat();
    let mut execute = be::bind_complete();
    for i in 0..rows {
        execute.extend(be::data_row(&[Some(&(i as i32).to_be_bytes())]));
    }
    execute.extend(be::command_complete(&format!("SELECT {rows}")));
    execute.extend(be::ready(b'I'));
    VecDeque::from([prepare, execute])
}

fn result(h: &Handle) -> (*const u8, usize) {
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_result(h.0, &mut len) };
    (ptr, len)
}

fn view(ptr: *const u8, len: usize) -> String {
    String::from_utf8(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()).unwrap()
}

#[test]
fn ffi_result_pointer_survives_every_call_except_the_next_result_or_finish() {
    for piece in [usize::MAX, 1] {
        let h = connected();
        assert_eq!(submit(&h, "select n from t", false) & ST_OUT, ST_OUT);
        let status = serve(&h, select_replies(2), piece);
        assert_eq!(status & ST_RESULT, ST_RESULT);

        let (ptr, len) = result(&h);
        assert!(!ptr.is_null());
        let json = view(ptr, len);
        assert!(json.starts_with("{\"columns\":[{\"name\":\"n\",\"oid\":23}],\"rows\":[[0],[1]]"), "{json}");

        // What the asyncio driver does while an awaiter still holds the view: more callbacks
        // (a Notice, the transport's EOF, the close path) and writing out what they queue.
        let status = feed(&h, &be::notice("later"));
        assert_eq!(status & ST_RESULT, 0, "a taken result is not handed out twice");
        assert!(unsafe { ffi_conn_failure(h.0) }.is_null());
        out(&h);
        unsafe { ffi_conn_terminate(h.0) };
        out(&h);
        assert_eq!(view(ptr, len), json, "result bytes changed under a held view");
        let eof = unsafe { ffi_conn_eof(h.0) };
        assert_eq!(eof & ST_FAILED, ST_FAILED);
        assert_eq!(view(ptr, len), json, "result bytes changed under a held view");
        let (again, again_len) = result(&h);
        assert!(again.is_null() && again_len == 0);
        unsafe { ffi_conn_free(h.0) };
    }
}

#[test]
fn ffi_out_pointer_stays_valid_until_the_next_out() {
    let h = connected();
    submit(&h, "select 1", false);
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_out(h.0, &mut len) };
    assert!(!ptr.is_null());
    let copy = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    // feeding, the status calls and a failed read of the connection's target do not move it
    feed(&h, &be::parameter_status("TimeZone", "UTC"));
    unsafe { ffi_conn_terminate(h.0) };
    assert_eq!(unsafe { std::slice::from_raw_parts(ptr, len) }, &copy[..]);
    let mut none = 0usize;
    assert!(unsafe { ffi_conn_out(h.0, &mut none) }.is_null() || none > 0); // the terminate message
    unsafe { ffi_conn_free(h.0) };
}

#[test]
fn ffi_deferred_result_is_rendered_on_a_worker_thread_while_the_loop_keeps_feeding() {
    let h = connected();
    assert_eq!(submit(&h, "select n from t", true) & ST_OUT, ST_OUT);
    let status = serve(&h, select_replies(1100), usize::MAX);
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let (ptr, len) = result(&h);
    assert_eq!(view(ptr, len), "{\"deferred\":true}");

    // the executor thread runs ffi_conn_finish ...
    let worker = Handle(h.0);
    let render = std::thread::spawn(move || {
        let worker = worker;
        let mut len = 0usize;
        let ptr = unsafe { ffi_conn_finish(worker.0, &mut len) };
        // what `_render_copy` does: copy out of the engine's buffer on the thread
        unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
    });
    // ... while the event loop thread keeps delivering what the socket reads (nothing it
    // touches is the deferred rows or the buffer finish writes)
    feed(&h, &be::notice("while rendering"));
    out(&h);
    let rendered = render.join().unwrap();
    let json = String::from_utf8(rendered).unwrap();
    assert!(json.starts_with("{\"columns\":[{\"name\":\"n\",\"oid\":23}],\"rows\":[[0],[1],"), "{}", &json[..80]);
    assert!(json.ends_with("],\"rows_affected\":1100}"));
    unsafe { ffi_conn_free(h.0) };
}

#[test]
fn ffi_finish_without_a_deferred_result_is_an_error_envelope_not_a_crash() {
    let h = connected();
    let mut len = 0usize;
    let ptr = unsafe { ffi_conn_finish(h.0, &mut len) };
    assert_eq!(view(ptr, len), "{\"error\":{\"message\":\"no deferred result\"}}");
    unsafe { ffi_conn_free(h.0) };
}

#[test]
fn ffi_free_in_every_state_frees_everything_once() {
    // mid-handshake
    let h = open();
    unsafe { ffi_conn_free(h.0) };
    // mid-statement (the statement future and the cache it owns are dropped with the handle)
    let h = connected();
    submit(&h, "select n from t", false);
    out(&h);
    unsafe { ffi_conn_free(h.0) };
    // statement half answered
    let h = connected();
    submit(&h, "select n from t", false);
    let mut replies = select_replies(3);
    replies.truncate(1);
    serve(&h, replies, 5);
    unsafe { ffi_conn_free(h.0) };
    // a result nobody took
    let h = connected();
    submit(&h, "select n from t", false);
    serve(&h, select_replies(3), usize::MAX);
    unsafe { ffi_conn_free(h.0) };
    // deferred rows nobody rendered
    let h = connected();
    submit(&h, "select n from t", true);
    serve(&h, select_replies(1100), usize::MAX);
    unsafe { ffi_conn_free(h.0) };
    // after EOF
    let h = connected();
    submit(&h, "select n from t", false);
    unsafe { ffi_conn_eof(h.0) };
    unsafe { ffi_conn_free(h.0) };
    // null is a no-op
    unsafe { ffi_conn_free(std::ptr::null_mut()) };
}

#[test]
fn ffi_eof_mid_statement_completes_it_with_an_error_envelope() {
    let h = connected();
    assert_eq!(submit(&h, "select n from t", false) & ST_OUT, ST_OUT);
    let status = unsafe { ffi_conn_eof(h.0) };
    assert_eq!(status & (ST_RESULT | ST_FAILED), ST_RESULT | ST_FAILED);
    let (ptr, len) = result(&h);
    let json = view(ptr, len);
    assert!(json.starts_with("{\"error\":"), "{json}");
    // later statements fail fast: the envelope is ready at once, nothing is written
    let status = submit(&h, "select 1", false);
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let (ptr, len) = result(&h);
    assert!(view(ptr, len).starts_with("{\"error\":"));
    // only the first statement's own request (Parse, Describe, Sync) was ever queued
    let queued = tags(&split_tagged(&out(&h)));
    assert_eq!(queued, "PDS");
    unsafe { ffi_conn_free(h.0) };
}

#[test]
fn ffi_second_statement_while_one_is_in_flight_is_refused_not_queued() {
    let h = connected();
    submit(&h, "select 1", false);
    let status = submit(&h, "select 2", false);
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let (ptr, len) = result(&h);
    assert!(view(ptr, len).contains("already in flight"));
    // the first one is still running and finishes normally
    let status = serve(&h, select_replies(1), usize::MAX);
    assert_eq!(status & ST_RESULT, ST_RESULT);
    let (ptr, len) = result(&h);
    assert!(view(ptr, len).contains("\"rows\":[[0]]"));
    unsafe { ffi_conn_free(h.0) };
}
