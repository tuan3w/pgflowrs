//! `Client::begin_unsynced` / `finish_begin` against a hand-scripted backend (no server): the
//! `BEGIN` of a transaction rides in the first statement's flight as Parse/Bind/Execute without a
//! Sync, and the statement that follows carries the Sync. Every way that flight can go wrong:
//!
//! * the statement is refused before anything of it goes to the wire (the Sync is then sent by
//!   `finish_begin`);
//! * the first statement is cancelled (dropped) before or after it went out;
//! * the stream ends between the `BEGIN` and its statement;
//! * the `BEGIN` itself fails (the server skips the statement behind it up to the Sync);
//! * the first statement fails and the block is aborted, then a `ROLLBACK`;
//! * a flight that is only the `BEGIN` and a Sync.
//!
//! After each of them the replies must still line up with the requests: the connection serves
//! the next statement and reports the server's transaction status (`I`, `T`, `E`).
mod common;

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

use common::backend as be;
use common::*;
use futures_util::StreamExt as _;
use sqlahydrate::sio::{Client, Core, Statement, ToSql};

fn ready_client() -> Client {
    let mut core = Core::new(&scripted_config("u", None));
    core.take_out();
    let client = Client::new(core);
    feed(&client, &be::greeting());
    assert!(client.core().borrow().is_ready());
    client
}

fn feed(client: &Client, data: &[u8]) {
    client.core().borrow_mut().feed(data);
}

fn out(client: &Client) -> Vec<u8> {
    client.core().borrow_mut().take_out().to_vec()
}

fn sent(client: &Client) -> String {
    tags(&split_frontend(&out(client)))
}

fn pending<T>(poll: Poll<T>) -> bool {
    poll.is_pending()
}

/// A prepared statement with `params` parameters and one text column.
fn prepared(client: &Client, params: &[u32]) -> Statement {
    let mut fut = Box::pin(client.prepare("select"));
    assert!(pending(poll_once(&mut fut)));
    out(client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(params));
    reply.extend(be::row_desc(&[("c", 25)]));
    reply.extend(be::ready(b'I'));
    feed(client, &reply);
    match poll_once(&mut fut) {
        Poll::Ready(r) => r.unwrap(),
        _ => panic!("prepare did not finish"),
    }
}

const NONE: &[&(dyn ToSql + Sync)] = &[];

/// What the backend answers to the flight's `P B E` of `BEGIN`.
fn begin_reply() -> Vec<u8> {
    let mut reply = be::parse_complete();
    reply.extend(be::bind_complete());
    reply.extend(be::command_complete("BEGIN"));
    reply
}

/// What it answers to a statement's `B E S` when it succeeds with the given rows.
fn rows_reply(rows: &[&[u8]], status: u8) -> Vec<u8> {
    let mut reply = be::bind_complete();
    for r in rows {
        reply.extend(be::data_row(&[Some(*r)]));
    }
    reply.extend(be::command_complete(&format!("SELECT {}", rows.len())));
    reply.extend(be::ready(status));
    reply
}

type Rows = Vec<Vec<u8>>;

/// Start `statement` and run its stream dry: its rows or the error's text.
fn run<'a>(client: &'a Client, statement: &'a Statement) -> Pin<Box<dyn Future<Output = Result<Rows, String>> + 'a>> {
    Box::pin(async move {
        let mut stream = client.query_raw(statement, NONE.iter().copied()).await.map_err(|e| e.detail())?;
        let mut rows = vec![];
        while let Some(item) = stream.next().await {
            let row = item.map_err(|e| e.detail())?;
            rows.push(row.get_raw(0).unwrap().to_vec());
        }
        Ok(rows)
    })
}

fn status(client: &Client) -> (u8, bool) {
    (client.txn_status(), client.in_block())
}

/// The next statement runs and gets exactly its own reply (the replies are aligned).
fn next_statement_is_aligned(client: &Client, statement: &Statement, status_after: u8) {
    let mut next = run(client, statement);
    assert!(pending(poll_once(&mut next)));
    assert_eq!(sent(client), "BES");
    feed(client, &rows_reply(&[b"mine"], status_after));
    match poll_once(&mut next) {
        Poll::Ready(Ok(rows)) => assert_eq!(rows, vec![b"mine".to_vec()]),
        other => panic!("the next statement did not get its own reply: {other:?}"),
    }
    assert_eq!(client.txn_status(), status_after);
    assert!(!client.core().borrow().has_out());
}

// -- the flight that works -------------------------------------------------------------------------

#[test]
fn the_begin_and_its_statement_leave_together_with_one_sync() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    assert_eq!(status(&client), (b'I', true), "the block is counted as open before the server says so");
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    assert_eq!(sent(&client), "PBEBES", "BEGIN's P B E, then the statement's B E and the one Sync");

    let mut reply = begin_reply();
    reply.extend(rows_reply(&[b"a", b"b"], b'T'));
    feed(&client, &reply);
    match poll_once(&mut first) {
        Poll::Ready(Ok(rows)) => assert_eq!(rows, vec![b"a".to_vec(), b"b".to_vec()]),
        other => panic!("{other:?}"),
    }
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))), "the statement carried the Sync: nothing to wait for");
    assert!(!client.core().borrow().has_out(), "and none is sent");
    assert_eq!(status(&client), (b'T', true));
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn a_reply_cut_at_every_byte_is_the_same_reply() {
    let mut reply = begin_reply();
    reply.extend(rows_reply(&[b"x"], b'T'));
    for cut in 0..reply.len() {
        let client = ready_client();
        let st = prepared(&client, &[]);
        let began = client.begin_unsynced().unwrap();
        let mut first = run(&client, &st);
        assert!(pending(poll_once(&mut first)));
        out(&client);
        feed(&client, &reply[..cut]);
        feed(&client, &reply[cut..]);
        assert_eq!(poll_once(&mut first), Poll::Ready(Ok(vec![b"x".to_vec()])), "cut at {cut}");
        let mut finish = Box::pin(client.finish_begin(began));
        assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))));
        assert_eq!(status(&client), (b'T', true));
    }
}

// -- a statement refused before the wire ------------------------------------------------------------

#[test]
fn a_statement_refused_before_the_wire_leaves_the_begin_to_a_sync_of_its_own() {
    let client = ready_client();
    let wrong = prepared(&client, &[23]); // takes a parameter; none is given
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    assert_eq!(sent(&client), "PBE");

    let mut refused = run(&client, &wrong);
    match poll_once(&mut refused) {
        Poll::Ready(Err(message)) => assert!(message.contains("parameters"), "{message}"),
        other => panic!("the statement must be refused at once: {other:?}"),
    }
    assert!(!client.core().borrow().has_out(), "nothing of the refused statement is queued");
    assert!(client.in_block(), "the BEGIN is still on its way");

    let mut finish = Box::pin(client.finish_begin(began));
    assert!(pending(poll_once(&mut finish)));
    assert_eq!(sent(&client), "S", "nothing carried the Sync, so finish_begin sends it");
    let mut reply = begin_reply();
    reply.extend(be::ready(b'T'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))));
    assert_eq!(status(&client), (b'T', true), "the block IS open on the server: the caller must know");
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn a_statement_refused_after_the_core_failed_fails_the_begin_too() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    client.core().borrow_mut().on_eof();
    let mut refused = run(&client, &st);
    match poll_once(&mut refused) {
        Poll::Ready(Err(message)) => assert!(message.contains("closed"), "{message}"),
        other => panic!("{other:?}"),
    }
    let mut finish = Box::pin(client.finish_begin(began));
    match poll_once(&mut finish) {
        Poll::Ready(Err(e)) => assert!(e.is_closed(), "{}", e.detail()),
        other => panic!("{other:?}"),
    }
}

// -- a cancelled first statement ----------------------------------------------------------------------

#[test]
fn a_first_statement_dropped_after_it_was_sent_is_drained_and_the_next_is_aligned() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    assert_eq!(sent(&client), "PBEBES");
    drop(first); // cancelled while the flight is out
    drop(began); // nobody finishes the BEGIN either

    let mut reply = begin_reply();
    reply.extend(rows_reply(&[b"abandoned"], b'T'));
    feed(&client, &reply);
    assert_eq!(status(&client), (b'T', true), "the server opened the block whatever the caller did");
    assert!(client.core().borrow().is_ready());
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn a_first_statement_dropped_half_way_through_its_rows_is_drained() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    out(&client);
    let mut head = begin_reply();
    head.extend(be::bind_complete());
    head.extend(be::data_row(&[Some(&b"one"[..])]));
    feed(&client, &head);
    assert!(pending(poll_once(&mut first)));
    drop(first);
    drop(began);
    let mut tail = be::data_row(&[Some(&b"two"[..])]);
    tail.extend(be::command_complete("SELECT 2"));
    tail.extend(be::ready(b'T'));
    feed(&client, &tail);
    assert_eq!(status(&client), (b'T', true));
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn a_begin_whose_statement_never_went_out_waits_for_the_next_statements_sync() {
    // the caller was cancelled between begin_unsynced and the statement: no Sync is out yet
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    assert_eq!(sent(&client), "PBE");
    drop(began);
    assert!(client.in_block());

    let mut next = run(&client, &st);
    assert!(pending(poll_once(&mut next)));
    assert_eq!(sent(&client), "BES");
    let mut reply = begin_reply();
    reply.extend(rows_reply(&[b"mine"], b'T'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut next), Poll::Ready(Ok(vec![b"mine".to_vec()])));
    assert_eq!(status(&client), (b'T', true));
    next_statement_is_aligned(&client, &st, b'T');
}

// -- the stream ends between the BEGIN and its statement ---------------------------------------------

#[test]
fn eof_between_the_begin_and_its_statement_fails_both_and_panics_nowhere() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    assert_eq!(sent(&client), "PBE");
    client.core().borrow_mut().on_eof();
    assert!(!client.core().borrow().is_ready());
    let failure = client.core().borrow().failure().cloned().expect("failed");
    assert!(failure.is_closed());

    let mut statement = run(&client, &st);
    assert!(matches!(poll_once(&mut statement), Poll::Ready(Err(m)) if m.contains("closed")));
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Err(e)) if e.is_closed()));
    assert!(!client.core().borrow().has_out(), "a dead connection writes nothing");
    assert!(client.begin_unsynced().is_err(), "and takes no further BEGIN");
}

#[test]
fn eof_with_the_statement_out_and_no_reply_fails_the_statement_and_the_begin() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    out(&client);
    client.core().borrow_mut().on_eof();
    assert!(matches!(poll_once(&mut first), Poll::Ready(Err(m)) if m.contains("closed")));
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Err(e)) if e.is_closed()));
}

#[test]
fn eof_after_the_begin_was_answered_but_before_the_statements_rows() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    out(&client);
    let mut reply = begin_reply();
    reply.extend(be::bind_complete());
    feed(&client, &reply);
    client.core().borrow_mut().on_eof();
    assert!(matches!(poll_once(&mut first), Poll::Ready(Err(_))));
    let mut finish = Box::pin(client.finish_begin(began));
    match poll_once(&mut finish) {
        Poll::Ready(Ok(())) => {} // the BEGIN itself had completed
        Poll::Ready(Err(e)) => assert!(e.is_closed(), "{}", e.detail()),
        Poll::Pending => panic!("a dead connection never leaves finish_begin waiting"),
    }
}

// -- the BEGIN fails ----------------------------------------------------------------------------------

#[test]
fn a_failing_begin_fails_finish_begin_and_the_statement_behind_it_gets_no_rows() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    assert_eq!(sent(&client), "PBEBES");

    // the server refuses the BEGIN, skips the statement's Bind/Execute up to the Sync
    let mut reply = be::parse_complete();
    reply.extend(be::error("ERROR", "25001", "no block today", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    match poll_once(&mut first) {
        Poll::Ready(Ok(rows)) => assert!(rows.is_empty(), "no rows can come of a skipped statement"),
        Poll::Ready(Err(_)) => {}
        Poll::Pending => panic!("the statement must end at the Sync"),
    }
    let mut finish = Box::pin(client.finish_begin(began));
    match poll_once(&mut finish) {
        Poll::Ready(Err(e)) => assert!(e.detail().contains("no block today"), "{}", e.detail()),
        other => panic!("the BEGIN's error is finish_begin's: {other:?}"),
    }
    assert_eq!(status(&client), (b'I', false), "no block is open");
    assert!(client.core().borrow().is_ready());
    next_statement_is_aligned(&client, &st, b'I');
}

#[test]
fn a_failing_begin_with_no_statement_behind_it_is_answered_by_finish_begins_sync() {
    let client = ready_client();
    let began = client.begin_unsynced().unwrap();
    out(&client);
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(pending(poll_once(&mut finish)));
    assert_eq!(sent(&client), "S");
    let mut reply = be::parse_complete();
    reply.extend(be::error("ERROR", "25001", "no block today", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Err(e)) if e.detail().contains("no block today")));
    assert_eq!(status(&client), (b'I', false));
}

// -- the first statement fails, then ROLLBACK --------------------------------------------------------

#[test]
fn a_failing_first_statement_leaves_the_block_aborted_until_rollback() {
    for fails_at_bind in [false, true] {
        let client = ready_client();
        let st = prepared(&client, &[]);
        let began = client.begin_unsynced().unwrap();
        let mut first = run(&client, &st);
        assert!(pending(poll_once(&mut first)));
        out(&client);

        let mut reply = begin_reply();
        if !fails_at_bind {
            reply.extend(be::bind_complete());
        }
        reply.extend(be::error("ERROR", "23505", "duplicate key", None, None));
        reply.extend(be::ready(b'E'));
        feed(&client, &reply);
        assert!(matches!(poll_once(&mut first), Poll::Ready(Err(m)) if m.contains("duplicate key")));
        let mut finish = Box::pin(client.finish_begin(began));
        assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))), "the BEGIN itself succeeded");
        assert_eq!(status(&client), (b'E', true), "the block is open and aborted");

        let mut rollback = Box::pin(client.batch_execute("ROLLBACK"));
        assert!(pending(poll_once(&mut rollback)));
        assert_eq!(sent(&client), "Q");
        let mut reply = be::command_complete("ROLLBACK");
        reply.extend(be::ready(b'I'));
        feed(&client, &reply);
        assert!(matches!(poll_once(&mut rollback), Poll::Ready(Ok(()))));
        assert_eq!(status(&client), (b'I', false), "no block after the ROLLBACK");
        next_statement_is_aligned(&client, &st, b'I');
    }
}

#[test]
fn a_rollback_queued_behind_an_unanswered_flight_is_answered_in_order() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut first = run(&client, &st);
    assert!(pending(poll_once(&mut first)));
    let mut rollback = Box::pin(client.batch_execute("ROLLBACK"));
    assert!(pending(poll_once(&mut rollback)));
    assert_eq!(sent(&client), "PBEBESQ");

    let mut reply = begin_reply();
    reply.extend(rows_reply(&[b"r"], b'T'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut first), Poll::Ready(Ok(vec![b"r".to_vec()])));
    assert!(pending(poll_once(&mut rollback)), "the ROLLBACK's own answer is still to come");
    let mut reply = be::command_complete("ROLLBACK");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut rollback), Poll::Ready(Ok(()))));
    drop(began);
    assert_eq!(status(&client), (b'I', false));
}

// -- a flight of a BEGIN and a Sync only -------------------------------------------------------------

#[test]
fn a_sync_only_flight_is_begin_then_sync_and_one_answer() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(pending(poll_once(&mut finish)));
    assert_eq!(sent(&client), "PBES");
    assert!(client.in_block());
    let mut reply = begin_reply();
    reply.extend(be::ready(b'T'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))));
    assert_eq!(status(&client), (b'T', true));
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn a_sync_only_flight_cut_at_every_byte() {
    let mut reply = begin_reply();
    reply.extend(be::ready(b'T'));
    for cut in 0..=reply.len() {
        let client = ready_client();
        let began = client.begin_unsynced().unwrap();
        let mut finish = Box::pin(client.finish_begin(began));
        assert!(pending(poll_once(&mut finish)));
        out(&client);
        feed(&client, &reply[..cut]);
        if cut < reply.len() {
            assert!(pending(poll_once(&mut finish)), "cut at {cut}");
        }
        feed(&client, &reply[cut..]);
        assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))), "cut at {cut}");
        assert_eq!(status(&client), (b'T', true));
    }
}

#[test]
fn a_sync_only_flight_dropped_while_waiting_leaves_an_aligned_connection() {
    let client = ready_client();
    let st = prepared(&client, &[]);
    let began = client.begin_unsynced().unwrap();
    let mut finish = Box::pin(client.finish_begin(began));
    assert!(pending(poll_once(&mut finish)));
    out(&client);
    drop(finish); // cancelled while its answer is out
    let mut reply = begin_reply();
    reply.extend(be::ready(b'T'));
    feed(&client, &reply);
    assert_eq!(status(&client), (b'T', true));
    next_statement_is_aligned(&client, &st, b'T');
}

#[test]
fn two_begins_in_a_row_are_answered_one_by_one() {
    // a caller that begins, is cancelled, and begins again before any answer came
    let client = ready_client();
    let st = prepared(&client, &[]);
    let first = client.begin_unsynced().unwrap();
    let second = client.begin_unsynced().unwrap();
    assert_eq!(sent(&client), "PBEPBE");
    drop(first);
    let mut statement = run(&client, &st);
    assert!(pending(poll_once(&mut statement)));
    assert_eq!(sent(&client), "BES");
    let mut reply = begin_reply();
    reply.extend(begin_reply());
    reply.extend(rows_reply(&[b"z"], b'T'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut statement), Poll::Ready(Ok(vec![b"z".to_vec()])));
    let mut finish = Box::pin(client.finish_begin(second));
    assert!(matches!(poll_once(&mut finish), Poll::Ready(Ok(()))));
    assert_eq!(status(&client), (b'T', true));
}
