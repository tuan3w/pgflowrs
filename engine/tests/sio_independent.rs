//! `Core::send_independent` / `Client::query_independent` against a hand-scripted backend (no
//! server): the statements of independent callers go out in one flight but each has its OWN
//! Sync, so the wire is `BES BES ..`, every statement ends at its own ReadyForQuery, an
//! ErrorResponse of one statement does not touch the others, and there is no closing Sync.
mod common;

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use common::backend as be;
use common::*;
use futures_util::StreamExt as _;
use sqlahydrate::sio::{Client, Core, Pipeline, Statement, ToSql};

type Items<'a> = [(&'a Statement, &'a [&'a (dyn ToSql + Sync)])];

fn core(user: &str, password: Option<&str>) -> Client {
    let mut core = Core::new(&scripted_config(user, password));
    core.take_out();
    Client::new(core)
}

fn ready_client() -> Client {
    let client = core("u", None);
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

fn pending<T>(poll: Poll<T>) -> bool {
    poll.is_pending()
}

fn prepared_params(client: &Client, params: &[u32], ncols: usize) -> Statement {
    let mut fut = Box::pin(client.prepare("select"));
    assert!(pending(poll_once(&mut fut)));
    out(client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(params));
    if ncols == 0 {
        reply.extend(be::no_data());
    } else {
        let names: Vec<String> = (0..ncols).map(|i| format!("c{i}")).collect();
        let fields: Vec<(&str, u32)> = names.iter().map(|n| (n.as_str(), 25u32)).collect();
        reply.extend(be::row_desc(&fields));
    }
    reply.extend(be::ready(b'I'));
    feed(client, &reply);
    match poll_once(&mut fut) {
        Poll::Ready(r) => r.unwrap(),
        _ => panic!("prepare did not finish"),
    }
}

fn prepared(client: &Client, ncols: usize) -> Statement {
    prepared_params(client, &[], ncols)
}

#[derive(Debug, PartialEq, Clone)]
enum Outcome {
    Done(Vec<Vec<Option<Vec<u8>>>>, Option<u64>),
    Failed(String),
}

type Progress = Rc<RefCell<Vec<Outcome>>>;

/// Drain every statement of `pipeline` in order, recording each outcome as it is known.
fn drain_progress(mut pipeline: Pipeline, progress: Progress) -> Pin<Box<dyn Future<Output = Result<(), String>>>> {
    Box::pin(async move {
        for stream in pipeline.statements() {
            let mut rows = vec![];
            let mut failure = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(row) => rows.push(raw_row(&row)),
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            progress.borrow_mut().push(match failure {
                Some(e) => Outcome::Failed(e.detail()),
                None => Outcome::Done(rows, stream.rows_affected()),
            });
        }
        pipeline.finished().await.map_err(|e| e.detail())
    })
}

fn start(client: &Client, items: &Items) -> Pipeline {
    match client.query_independent(items) {
        Ok(pipeline) => pipeline,
        Err((i, e)) => panic!("statement {i} did not encode: {}", e.detail()),
    }
}

fn row(cells: &[&[u8]]) -> Vec<u8> {
    let cells: Vec<Option<&[u8]>> = cells.iter().map(|c| Some(*c)).collect();
    be::data_row(&cells)
}

fn answered(rows: &[&[u8]], tag: &str) -> Vec<u8> {
    let mut reply = be::bind_complete();
    for r in rows {
        reply.extend(row(&[r]));
    }
    reply.extend(be::command_complete(tag));
    reply.extend(be::ready(b'I'));
    reply
}

fn failed_at_execute(code: &str, message: &str) -> Vec<u8> {
    let mut reply = be::bind_complete();
    reply.extend(be::error("ERROR", code, message, None, None));
    reply.extend(be::ready(b'I'));
    reply
}

fn done(rows: &[&[u8]], affected: u64) -> Outcome {
    Outcome::Done(rows.iter().map(|r| vec![Some(r.to_vec())]).collect(), Some(affected))
}

const NONE: &[&(dyn ToSql + Sync)] = &[];

// -- the wire shape --------------------------------------------------------------------------------

#[test]
fn every_statement_is_a_bind_an_execute_and_its_own_sync() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE)]);
    let sent = split_frontend(&out(&client));
    assert_eq!(tags(&sent), "BESBESBES");
    for i in 0..3 {
        assert!(sent[i * 3].1.starts_with(b"\0s0\0"), "unnamed portal, the prepared statement's name");
        assert_eq!(sent[i * 3 + 2].1, b"", "a Sync has no body");
    }
    drop(pipeline);

    let pipeline = start(&client, &[(&st, NONE)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "BES");
    drop(pipeline);
}

#[test]
fn an_empty_call_sends_nothing_and_has_nothing_to_wait_for() {
    let client = ready_client();
    let pipeline = start(&client, &[]);
    assert!(!client.core().borrow().has_out(), "no closing Sync either");
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert!(progress.borrow().is_empty());
    // the connection is as it was: the next request gets the next reply
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    assert_eq!(tags(&split_frontend(&out(&client))), "Q");
}

#[test]
fn parameters_are_bound_per_statement() {
    let client = ready_client();
    let a = prepared_params(&client, &[23], 1);
    let b = prepared_params(&client, &[25, 23], 1);
    let one: &[&(dyn ToSql + Sync)] = &[&7i32];
    let two: &[&(dyn ToSql + Sync)] = &[&"x", &9i32];
    let pipeline = start(&client, &[(&a, one), (&b, two), (&a, one)]);
    let sent = split_frontend(&out(&client));
    assert_eq!(tags(&sent), "BESBESBES");
    assert!(sent[0].1.windows(4).any(|w| w == 7i32.to_be_bytes()));
    assert!(sent[3].1.windows(1).any(|w| w == b"x"));
    assert!(sent[3].1.windows(4).any(|w| w == 9i32.to_be_bytes()));
    drop(pipeline);
}

// -- replies ----------------------------------------------------------------------------------------

#[test]
fn a_statement_ends_at_its_own_ready_for_query_not_at_its_command_complete() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    assert!(pending(poll_once(&mut fut)));

    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(be::command_complete("SELECT 1"));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    assert!(progress.borrow().is_empty(), "the commit that follows the CommandComplete is not confirmed yet");
    feed(&client, &be::ready(b'I'));
    assert!(pending(poll_once(&mut fut)));
    assert_eq!(*progress.borrow(), vec![done(&[b"a"], 1)]);

    feed(&client, &failed_at_execute("22012", "boom"));
    assert!(pending(poll_once(&mut fut)));
    assert_eq!(progress.borrow().len(), 2);
    assert!(matches!(&progress.borrow()[1], Outcome::Failed(m) if m.contains("boom")));

    feed(&client, &answered(&[b"z"], "SELECT 1"));
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(progress.borrow()[2], done(&[b"z"], 1));
    assert!(client.core().borrow().is_ready());
    assert!(!client.core().borrow().has_out(), "there is no closing Sync to send or to wait for");
}

#[test]
fn an_error_of_statement_k_does_not_affect_the_others() {
    for k in 0..3 {
        let client = ready_client();
        let st = prepared(&client, 1);
        let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE)]);
        out(&client);
        let progress: Progress = Default::default();
        let mut fut = drain_progress(pipeline, progress.clone());
        let mut reply = Vec::new();
        for i in 0..3 {
            reply.extend(if i == k { failed_at_execute("23505", "duplicate key") } else { answered(&[&[b'a' + i as u8]], "SELECT 1") });
        }
        feed(&client, &reply);
        assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())), "k = {k}");
        let outcomes = progress.borrow();
        for (i, outcome) in outcomes.iter().enumerate() {
            if i == k {
                assert!(matches!(outcome, Outcome::Failed(m) if m.contains("duplicate key")), "k = {k}: {outcome:?}");
            } else {
                assert_eq!(*outcome, done(&[&[b'a' + i as u8]], 1), "k = {k}, statement {i}");
            }
        }
        assert!(client.core().borrow().is_ready(), "k = {k}");
        assert!(client.core().borrow().failure().is_none());
    }
}

#[test]
fn every_statement_failing_leaves_the_connection_usable() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = failed_at_execute("22012", "first");
    reply.extend(failed_at_execute("22012", "second"));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert!(matches!(&progress.borrow()[0], Outcome::Failed(m) if m.contains("first")));
    assert!(matches!(&progress.borrow()[1], Outcome::Failed(m) if m.contains("second")));
    let pipeline = start(&client, &[(&st, NONE)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "BES");
    drop(pipeline);
}

#[test]
fn an_error_after_rows_gives_the_rows_then_the_error_and_a_commit_error_is_the_statements() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    // statement 0: rows, a CommandComplete, then its implicit commit fails (a deferred constraint)
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::error("ERROR", "23505", "deferred constraint", None, None));
    reply.extend(be::ready(b'I'));
    reply.extend(answered(&[b"b"], "SELECT 1"));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert!(matches!(&progress.borrow()[0], Outcome::Failed(m) if m.contains("deferred constraint")));
    assert_eq!(progress.borrow()[1], done(&[b"b"], 1));
}

#[test]
fn replies_are_matched_in_order_however_the_bytes_are_cut() {
    let mut expected: Option<Vec<Outcome>> = None;
    for plan in [Plan::Whole, Plan::Each(1), Plan::Each(3), Plan::Random { seed: 1, max: 7 }, Plan::Random { seed: 99, max: 40 }] {
        let client = ready_client();
        let st = prepared(&client, 1);
        let wide = prepared(&client, 2);
        let pipeline = start(&client, &[(&st, NONE), (&wide, NONE), (&st, NONE), (&st, NONE)]);
        out(&client);
        let progress: Progress = Default::default();
        let mut fut = drain_progress(pipeline, progress.clone());
        let mut reply = answered(&[b"a", b"b"], "SELECT 2");
        reply.extend(be::bind_complete());
        reply.extend(be::data_row(&[Some(b"x"), None]));
        reply.extend(be::command_complete("SELECT 1"));
        reply.extend(be::ready(b'I'));
        reply.extend(failed_at_execute("22012", "boom"));
        reply.extend(answered(&[], "UPDATE 7"));
        let mut rng = Rng(plan.seed());
        let mut finished = None;
        for piece in plan.split(&mut rng, &reply) {
            feed(&client, piece);
            if let Poll::Ready(r) = poll_once(&mut fut) {
                assert!(finished.is_none());
                finished = Some(r);
            }
        }
        assert_eq!(finished, Some(Ok(())), "{plan:?}");
        let got = progress.borrow().clone();
        assert_eq!(got.len(), 4, "{plan:?}");
        assert_eq!(got[0], done(&[b"a", b"b"], 2));
        assert_eq!(got[1], Outcome::Done(vec![vec![Some(b"x".to_vec()), None]], Some(1)));
        assert!(matches!(&got[2], Outcome::Failed(m) if m.contains("boom")));
        assert_eq!(got[3], Outcome::Done(vec![], Some(7)));
        match &expected {
            Some(first) => assert_eq!(&got, first, "{plan:?}"),
            None => expected = Some(got),
        }
    }
}

#[test]
fn a_statement_without_columns_reports_its_affected_rows() {
    let client = ready_client();
    let insert = prepared(&client, 0);
    let pipeline = start(&client, &[(&insert, NONE), (&insert, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = answered(&[], "INSERT 0 3");
    reply.extend(be::bind_complete());
    reply.extend(be::empty_query());
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(*progress.borrow(), vec![Outcome::Done(vec![], Some(3)), Outcome::Done(vec![], Some(0))]);
}

#[test]
fn a_row_with_the_wrong_cell_count_fails_that_statement_only() {
    let client = ready_client();
    let st = prepared(&client, 2);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = be::bind_complete();
    reply.extend(be::data_row(&[Some(b"only one")]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    reply.extend(be::bind_complete());
    reply.extend(be::data_row(&[Some(b"a"), Some(b"b")]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert!(matches!(&progress.borrow()[0], Outcome::Failed(m) if m.contains("DataRow does not match")));
    assert_eq!(progress.borrow()[1], Outcome::Done(vec![vec![Some(b"a".to_vec()), Some(b"b".to_vec())]], Some(1)));
}

// -- refused calls ----------------------------------------------------------------------------------

#[test]
fn a_statement_that_cannot_be_bound_fails_the_call_with_its_index_and_queues_nothing() {
    let client = ready_client();
    let ok = prepared_params(&client, &[23], 1);
    let one: &[&(dyn ToSql + Sync)] = &[&1i32];
    let wrong_type: &[&(dyn ToSql + Sync)] = &[&"text for an int4"];
    match client.query_independent(&[(&ok, one), (&ok, one), (&ok, wrong_type), (&ok, one)]) {
        Err((2, e)) => assert!(e.detail().starts_with("error serializing parameter 0"), "{}", e.detail()),
        _ => panic!("statement 2 cannot be bound"),
    }
    assert!(!client.core().borrow().has_out(), "no byte of statements 0 and 1 may stay queued");
    match client.query_independent(&[(&ok, NONE), (&ok, one)]) {
        Err((0, e)) => assert_eq!(e.detail(), "expected 1 parameters but got 0"),
        _ => panic!("statement 0 has the wrong parameter count"),
    }
    match client.query_independent(&[(&ok, one), (&ok, one), (&ok, NONE)]) {
        Err((2, e)) => assert_eq!(e.detail(), "expected 1 parameters but got 0"),
        _ => panic!("statement 2 has the wrong parameter count"),
    }
    assert!(!client.core().borrow().has_out());
    // no operation was queued either: the next request is answered by its own reply
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    assert_eq!(tags(&split_frontend(&out(&client))), "Q");
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut next), Poll::Ready(Ok(()))));
    // and the good statements go out
    let pipeline = start(&client, &[(&ok, one), (&ok, one)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "BESBES");
    drop(pipeline);
}

#[test]
fn an_unbindable_statement_leaves_only_the_pending_close_batch_queued() {
    let client = ready_client();
    let ok = prepared_params(&client, &[23], 1);
    drop(prepared(&client, 1));
    let one: &[&(dyn ToSql + Sync)] = &[&1i32];
    let wrong: &[&(dyn ToSql + Sync)] = &[&"x"];
    match client.query_independent(&[(&ok, one), (&ok, wrong)]) {
        Err((1, _)) => {}
        _ => panic!("statement 1 cannot be bound"),
    }
    // the closer that was flushed ahead of the encoding is a request of its own; the statements are gone
    assert_eq!(tags(&split_frontend(&out(&client))), "CS");
    let pipeline = start(&client, &[(&ok, one)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "BES", "the Close batch goes out once");
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = be::close_complete();
    reply.extend(be::ready(b'I'));
    reply.extend(answered(&[b"a"], "SELECT 1"));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(*progress.borrow(), vec![done(&[b"a"], 1)]);
}

#[test]
fn a_core_that_is_not_ready_refuses_the_call_and_queues_nothing() {
    let client = ready_client();
    let st = prepared(&client, 1);

    // still in the startup handshake
    let starting = core("u", None);
    match starting.query_independent(&[(&st, NONE)]) {
        Err((0, e)) => assert!(e.is_closed(), "{}", e.detail()),
        _ => panic!("a core in startup must refuse"),
    }
    assert!(!starting.core().borrow().has_out());

    // failed by the server
    let failing = core("u", None);
    feed(&failing, &be::error("FATAL", "28P01", "password authentication failed", None, None));
    match failing.query_independent(&[(&st, NONE), (&st, NONE)]) {
        Err((0, e)) => assert!(e.detail().contains("password authentication failed"), "{}", e.detail()),
        _ => panic!("a failed core must refuse"),
    }
    assert!(!failing.core().borrow().has_out());

    // after EOF
    client.core().borrow_mut().on_eof();
    match client.query_independent(&[(&st, NONE)]) {
        Err((0, e)) => assert!(e.is_closed()),
        _ => panic!("a closed core must refuse"),
    }
    assert!(!client.core().borrow().has_out());
    // an empty call is refused too: there is nothing to do and no connection to do it on
    assert!(client.query_independent(&[]).is_err());
}

// -- abandonment ------------------------------------------------------------------------------------

#[test]
fn an_abandoned_flight_is_drained_statement_by_statement_and_the_next_request_gets_its_own_reply() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE)]);
    out(&client);
    drop(pipeline);
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    out(&client);
    // the abandoned statements' replies: success, an error, success - each closed by its own ReadyForQuery
    let mut reply = answered(&[b"a"], "SELECT 1");
    reply.extend(failed_at_execute("22012", "boom"));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut next)), "two of three abandoned replies are not the next request's");
    feed(&client, &answered(&[b"c"], "SELECT 1"));
    assert!(pending(poll_once(&mut next)), "the last abandoned ReadyForQuery is not the next request's reply");
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut next), Poll::Ready(Ok(()))));
    assert!(client.core().borrow().is_ready());
    assert!(client.core().borrow().failure().is_none());
}

#[test]
fn abandoning_after_some_statements_finished_keeps_the_rest_aligned() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    feed(&client, &answered(&[b"a"], "SELECT 1"));
    let mut half = be::bind_complete();
    half.extend(row(&[b"b"]));
    feed(&client, &half);
    assert!(pending(poll_once(&mut fut)));
    assert_eq!(progress.borrow().len(), 1);
    drop(fut); // the caller is cancelled in the middle of statement 1
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    out(&client);
    let mut rest = be::command_complete("SELECT 1");
    rest.extend(be::ready(b'I'));
    rest.extend(answered(&[b"c"], "SELECT 1"));
    feed(&client, &rest);
    assert!(pending(poll_once(&mut next)));
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut next), Poll::Ready(Ok(()))));
}

// -- end of file -------------------------------------------------------------------------------------

#[test]
fn eof_mid_flight_keeps_the_confirmed_statements_and_fails_every_other() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE), (&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = answered(&[b"a"], "SELECT 1");
    // statement 1: rows and CommandComplete, but its ReadyForQuery (the commit) never comes
    reply.extend(be::bind_complete());
    reply.extend(row(&[b"b"]));
    reply.extend(be::command_complete("SELECT 1"));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    client.core().borrow_mut().on_eof();
    // there is no closing Sync whose failure would report it: the error is in each statement
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    let got = progress.borrow().clone();
    assert_eq!(got[0], done(&[b"a"], 1));
    for outcome in &got[1..] {
        assert_eq!(*outcome, Outcome::Failed("connection closed".into()));
    }
    assert_eq!(got.len(), 4);
    assert!(client.core().borrow().failure().is_some());
    match client.query_independent(&[(&st, NONE)]) {
        Err((0, e)) => assert!(e.is_closed()),
        _ => panic!("a failed connection must refuse a flight"),
    }
    assert!(!client.core().borrow().has_out());
}

#[test]
fn eof_before_the_first_reply_fails_every_statement() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    client.core().borrow_mut().on_eof();
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(*progress.borrow(), vec![Outcome::Failed("connection closed".into()); 2]);
}

// -- interleaving ------------------------------------------------------------------------------------

#[test]
fn closers_go_out_in_front_of_the_flight_and_their_reply_is_discarded() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let (gone_a, gone_b) = (prepared(&client, 1), prepared(&client, 1));
    drop(gone_a);
    drop(gone_b);
    let pipeline = start(&client, &[(&st, NONE), (&st, NONE)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "CCSBESBES", "two Close messages and one Sync in front");
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = be::close_complete();
    reply.extend(be::close_complete());
    reply.extend(be::ready(b'I'));
    reply.extend(answered(&[b"a"], "SELECT 1"));
    reply.extend(answered(&[b"b"], "SELECT 1"));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(*progress.borrow(), vec![done(&[b"a"], 1), done(&[b"b"], 1)]);

    // a second flight does not repeat the Close batch; a statement dropped in between joins the next one
    drop(prepared(&client, 1));
    let pipeline = start(&client, &[(&st, NONE)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "CSBES");
    drop(pipeline);
}

#[test]
fn an_error_in_the_close_batch_is_swallowed() {
    let client = ready_client();
    let st = prepared(&client, 1);
    drop(prepared(&client, 1));
    let pipeline = start(&client, &[(&st, NONE)]);
    out(&client);
    let progress: Progress = Default::default();
    let mut fut = drain_progress(pipeline, progress.clone());
    let mut reply = be::error("ERROR", "26000", "prepared statement does not exist", None, None);
    reply.extend(be::ready(b'I'));
    reply.extend(answered(&[b"a"], "SELECT 1"));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut fut), Poll::Ready(Ok(())));
    assert_eq!(*progress.borrow(), vec![done(&[b"a"], 1)]);
}

#[test]
fn flights_pipelines_and_simple_requests_queue_behind_each_other_in_order() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let first = start(&client, &[(&st, NONE), (&st, NONE)]);
    let second = match client.query_pipeline(&[(&st, NONE), (&st, NONE)]) {
        Ok(p) => p,
        Err((i, e)) => panic!("{i}: {}", e.detail()),
    };
    let third = start(&client, &[(&st, NONE)]);
    let mut simple = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut simple)));
    assert_eq!(tags(&split_frontend(&out(&client))), "BESBES" .to_string() + "BEBES" + "BES" + "Q");
    let (p1, p2, p3): (Progress, Progress, Progress) = Default::default();
    let mut f1 = drain_progress(first, p1.clone());
    let mut f2 = drain_progress(second, p2.clone());
    let mut f3 = drain_progress(third, p3.clone());

    let mut reply = answered(&[b"a"], "SELECT 1");
    reply.extend(failed_at_execute("22012", "boom"));
    // the pipeline: one Sync at the end, its error skips the rest
    reply.extend(be::bind_complete());
    reply.extend(row(&[b"c"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::error("ERROR", "22012", "pipeline boom", None, None));
    reply.extend(be::ready(b'I'));
    reply.extend(answered(&[b"e"], "SELECT 1"));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert_eq!(poll_once(&mut f1), Poll::Ready(Ok(())));
    assert_eq!(poll_once(&mut f2), Poll::Ready(Ok(())));
    assert_eq!(poll_once(&mut f3), Poll::Ready(Ok(())));
    assert!(matches!(poll_once(&mut simple), Poll::Ready(Ok(()))));
    assert_eq!(p1.borrow()[0], done(&[b"a"], 1));
    assert!(matches!(&p1.borrow()[1], Outcome::Failed(m) if m.contains("boom")));
    assert!(matches!(&p2.borrow()[0], Outcome::Done(rows, _) if rows.len() == 1));
    assert!(matches!(&p2.borrow()[1], Outcome::Failed(m) if m.contains("pipeline boom")));
    assert_eq!(p3.borrow()[0], done(&[b"e"], 1));
    assert!(client.core().borrow().is_ready());
}

// -- robustness --------------------------------------------------------------------------------------

#[test]
fn arbitrary_backend_messages_never_panic_and_every_statement_ends_after_eof() {
    let mut rng = Rng(0x5EED_1DE0_0001);
    for round in 0..400 {
        let client = ready_client();
        let st = prepared(&client, 1);
        let count = 1 + rng.below(4);
        let items: Vec<(&Statement, &[&(dyn ToSql + Sync)])> = (0..count).map(|_| (&st, NONE)).collect();
        let pipeline = start(&client, &items);
        out(&client);
        let progress: Progress = Default::default();
        let mut fut = drain_progress(pipeline, progress.clone());
        let mut stream = Vec::new();
        for _ in 0..rng.below(14) {
            stream.extend(match rng.below(11) {
                0 => be::bind_complete(),
                1 => row(&[b"v"]),
                2 => be::data_row(&[Some(b"a"), Some(b"b")]),
                3 => be::data_row(&[]),
                4 => be::command_complete("SELECT 1"),
                5 => be::error("ERROR", "22012", "boom", None, None),
                6 => be::ready(b'I'),
                7 => be::empty_query(),
                8 => be::notice("n"),
                9 => be::no_data(),
                _ => (0..rng.below(12)).map(|_| rng.next() as u8).collect(),
            });
        }
        let cut = if stream.is_empty() { 0 } else { rng.below(stream.len() + 1) };
        let mut done = false;
        for piece in [&stream[..cut], &stream[cut..]] {
            feed(&client, piece);
            out(&client);
            done = done || matches!(poll_once(&mut fut), Poll::Ready(_));
        }
        if !done {
            client.core().borrow_mut().on_eof();
            assert!(matches!(poll_once(&mut fut), Poll::Ready(_)), "round {round}: still pending after EOF");
        }
        assert_eq!(progress.borrow().len(), count, "round {round}");
    }
}
