//! Kani proofs for the sans-IO core (`cargo kani`, see verification/README.md).
//!
//! Every harness runs `Core` on symbolic bytes of bounded length and checks, for
//! ALL such inputs: no panic (including slice/array bounds, `unwrap`, and the
//! arithmetic overflow checks Kani adds), and the stated invariants.
//! This is a child module of `sio` so it can see the private state the proofs
//! talk about (`Core::state`, `Core::ops`, `Row::ranges`, ...).

use super::*;

/// Bytes the symbolic server sends: every input of up to this many bytes is checked.
/// Eight bytes hold any message with a short body (ReadyForQuery is 6, an empty
/// ErrorResponse 6, CommandComplete with an empty tag 6, a zero-column DataRow 7).
const N: usize = 8;
/// A DataRow with one NULL column is 11 bytes.
const N_ROW: usize = 11;
/// `HashMap::new` seeds its hasher through `getrandom`, which Kani cannot execute:
/// the harnesses that build a `Core` replace the seed with a fixed one. The hasher
/// only matters to the type cache, which none of these proofs reach.
fn fixed_random_state() -> std::hash::RandomState {
    // SAFETY: `RandomState` is two `u64` keys; every bit pattern is a valid one.
    unsafe { std::mem::zeroed() }
}


fn config(password: Option<Vec<u8>>) -> ConnConfig {
    ConnConfig {
        host: Host::Tcp(String::new()),
        port: 5432,
        user: String::new(),
        password,
        startup: Vec::new(),
        connect_timeout: None,
        keepalive: None,
        tcp_user_timeout: None,
    }
}

fn ready_core() -> Core {
    let mut core = Core::new(&config(None));
    core.state = State::Ready;
    core
}

fn columns(n: usize) -> Arc<[Column]> {
    let column = || Column::new(String::from("c"), Type::BYTEA);
    match n {
        0 => Arc::new([]),
        1 => Arc::new([column()]),
        _ => Arc::new([column(), column()]),
    }
}

fn symbolic() -> ([u8; N], usize) {
    symbolic_n::<N>()
}

fn symbolic_n<const M: usize>() -> ([u8; M], usize) {
    let data: [u8; M] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= M);
    (data, len)
}

fn in_queue(core: &Core, op: &OpRef) -> bool {
    core.ops.iter().any(|queued| Rc::ptr_eq(queued, op))
}

/// What must hold of any core after any `feed`, whatever was queued.
fn check_core(core: &Core, tracked: &[&OpRef]) {
    if core.state == State::Failed {
        assert!(core.failure.is_some());
        assert!(core.ops.is_empty());
        for op in tracked {
            let op = op.borrow();
            assert!(op.done);
            assert!(op.error.is_some());
        }
    } else {
        assert!(core.failure.is_none());
        // An op leaves the queue exactly when it is done: `done` is only set by
        // ReadyForQuery (and by `fail`, excluded here), and `ReadyForQuery` is
        // the only thing that pops.
        for op in tracked {
            assert!(op.borrow().done == !in_queue(core, op));
        }
    }
}

fn check_rows(op: &OpRef, ncols: usize) {
    let op = op.borrow();
    for row in op.rows.iter() {
        assert!(row.columns().len() == ncols);
        assert!(row.ranges.len() == ncols);
        let buffer_len = row.body.buffer().len();
        for idx in 0..ncols {
            if let Some(cell) = row.get_raw(idx) {
                assert!(cell.len() <= buffer_len);
            }
            let got: Result<Option<&[u8]>, Error> = row.try_get(idx);
            assert!(got.is_ok());
            leak(got);
        }
        // `try_get` rejects a column that does not exist instead of indexing.
        let beyond: Result<Option<&[u8]>, Error> = row.try_get(ncols);
        refused(beyond);
    }
}

/// SCRAM's `new` draws a random nonce (`rand`), which Kani's compiler cannot
/// translate; the proofs that feed a core in startup exclude the SASL exchange
/// (it is covered by tests/sio_scripted.rs and the fuzz target).
fn scram_unused(
    _password: &[u8],
    _channel_binding: sasl::ChannelBinding,
) -> ScramSha256 {
    kani::assume(false);
    unreachable!()
}

/// MD5 is a pure function of its inputs; the proofs treat the digest as opaque.
fn md5_opaque(_user: &[u8], _password: &[u8], _salt: [u8; 4]) -> String {
    String::from("md5")
}

/// The startup (authentication) half of `Core` pulls in SCRAM's random number
/// generator, which Kani's compiler cannot translate. Harnesses that never feed
/// a core still in startup replace it; the startup state is proved separately.
fn startup_unused(_core: &mut Core, _message: Message) {
    kani::assume(false);
}

/// Kani unrolls the drop glue of `Core`, `Error` and the op queue to its unwind
/// bound (`Type` and `Kind` are mutually recursive), which costs gigabytes and
/// proves nothing about the protocol. The harnesses end by leaking what they built.
fn leak<T>(value: T) {
    std::mem::forget(value);
}

/// `r` is the error `Core` gives for a refused request.
fn refused<T>(r: Result<T, Error>) {
    assert!(r.is_err());
    leak(r);
}

// -- startup ------------------------------------------------------------------------------

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(postgres_protocol::authentication::sasl::ScramSha256::new, scram_unused)]
#[kani::stub(postgres_protocol::authentication::md5_hash, md5_opaque)]
#[kani::unwind(12)]
fn feed_startup_without_password() {
    let mut core = Core::new(&config(None));
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[]);
    if core.state == State::Failed {
        // the error that failed the connect renders
        let failure = core.failure().unwrap();
        leak(failure.detail());
    }
    leak(core);
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(postgres_protocol::authentication::sasl::ScramSha256::new, scram_unused)]
#[kani::stub(postgres_protocol::authentication::md5_hash, md5_opaque)]
#[kani::unwind(12)]
fn feed_startup_with_password() {
    let mut core = Core::new(&config(Some(b"pw".to_vec())));
    let (data, len) = symbolic();
    // AuthenticationSASL starts a SCRAM exchange with random bytes (`rand`): not
    // modelled by Kani, covered by the fuzz target and tests/sio_scripted.rs.
    kani::assume(len < 9 || data[0] != b'R' || data[5..9] != [0, 0, 0, 10]);
    core.feed(&data[..len]);
    check_core(&core, &[]);
    leak(core);
}

/// The same bytes in two feeds: a message split anywhere across feeds parses the
/// same way, and an incomplete frame stays buffered.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(postgres_protocol::authentication::sasl::ScramSha256::new, scram_unused)]
#[kani::stub(postgres_protocol::authentication::md5_hash, md5_opaque)]
#[kani::unwind(12)]
fn feed_startup_split_in_two() {
    let mut core = Core::new(&config(None));
    let (data, len) = symbolic();
    let at: usize = kani::any();
    kani::assume(at <= len);
    core.feed(&data[..at]);
    core.feed(&data[at..len]);
    check_core(&core, &[]);

    let mut whole = Core::new(&config(None));
    whole.feed(&data[..len]);
    assert!((core.state == State::Failed) == (whole.state == State::Failed));
    assert!((core.state == State::Ready) == (whole.state == State::Ready));
    leak((core, whole));
}

// -- ready state, one request of each kind queued ------------------------------------------

fn ready_with(kind: OpKind) -> (Core, OpRef) {
    let mut core = ready_core();
    let op = core.enqueue(kind).ok().unwrap();
    (core, op)
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(12)]
fn feed_ready_prepare() {
    let (mut core, op) = ready_with(OpKind::Prepare);
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[&op]);
    leak((core, op));
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(12)]
fn feed_ready_simple() {
    let collect: bool = kani::any();
    let (mut core, op) = ready_with(OpKind::Simple { collect });
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[&op]);
    leak((core, op));
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(14)]
fn feed_ready_execute_rows_stay_in_bounds() {
    let ncols: usize = kani::any();
    kani::assume(ncols >= 1 && ncols <= 2);
    let (mut core, op) = ready_with(OpKind::Execute(columns(ncols)));
    let (data, len) = symbolic_n::<N_ROW>();
    core.feed(&data[..len]);
    check_core(&core, &[&op]);
    check_rows(&op, ncols);
    leak((core, op));
}

/// Zero-column statements (DDL, `INSERT` without `RETURNING`): any DataRow is a
/// protocol error, never a row.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(12)]
fn feed_ready_execute_no_columns() {
    let (mut core, op) = ready_with(OpKind::Execute(columns(0)));
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[&op]);
    check_rows(&op, 0);
    assert!(op.borrow().rows.is_empty());
    leak((core, op));
}

/// A `Close` batch (a dropped statement's) ahead of a request: the Discard op is
/// queued first and completes first.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(12)]
fn feed_ready_discard_then_simple() {
    let mut core = ready_core();
    core.closers.borrow_mut().push(String::from("s0"));
    let op = core.enqueue(OpKind::Simple { collect: false }).ok().unwrap();
    assert!(core.ops.len() == 2);
    let discard = core.ops.front().cloned().unwrap();
    assert!(matches!(discard.borrow().kind, OpKind::Discard));
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[&discard, &op]);
    if core.state != State::Failed {
        // FIFO: the request cannot finish before the Close batch ahead of it
        assert!(!op.borrow().done || discard.borrow().done);
    }
    leak((core, op, discard));
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(12)]
fn feed_ready_two_pipelined() {
    let mut core = ready_core();
    let first = core.enqueue(OpKind::Simple { collect: false }).ok().unwrap();
    let second = core.enqueue(OpKind::Prepare).ok().unwrap();
    let (data, len) = symbolic();
    core.feed(&data[..len]);
    check_core(&core, &[&first, &second]);
    if core.state != State::Failed {
        assert!(!second.borrow().done || first.borrow().done);
    }
    leak((core, first, second));
}

// -- failure ---------------------------------------------------------------------------------

fn kind_of(tag: u8) -> OpKind {
    match tag % 3 {
        0 => OpKind::Prepare,
        1 => OpKind::Simple { collect: tag & 4 != 0 },
        _ => OpKind::Discard,
    }
}

/// `fail` (what EOF and every protocol error call) completes every op in the
/// queue with an error, whatever mix is queued and whatever else has happened.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::unwind(6)]
fn fail_completes_every_op() {
    let mut core = ready_core();
    let mut ops = Vec::new();
    let queued: usize = kani::any();
    kani::assume(queued <= 3);
    for _ in 0..queued {
        let tag: u8 = kani::any();
        ops.push(core.enqueue(kind_of(tag)).ok().unwrap());
    }
    assert!(core.ops.len() == queued);
    let finished_first: bool = kani::any();
    if finished_first && queued > 0 {
        // the head completes normally before the failure
        let head = core.ops.pop_front().unwrap();
        head.borrow_mut().done = true;
    }
    let eof: bool = kani::any();
    if eof {
        core.on_eof();
    } else {
        core.fail(Error::unexpected());
    }
    assert!(core.state == State::Failed);
    assert!(core.ops.is_empty());
    assert!(core.failure().is_some());
    for op in &ops {
        assert!(op.borrow().done);
    }
    for (i, op) in ops.iter().enumerate() {
        // an op that finished before the failure keeps its (empty) outcome; every
        // other one carries the failure
        if !(finished_first && i == 0) {
            assert!(op.borrow().error.is_some());
        }
    }
    // a second failure changes nothing
    let first = core.failure().unwrap().detail();
    core.fail(Error::io("later"));
    assert!(core.failure().unwrap().detail() == first);
    leak((core, ops, first));
}

/// Nothing can be queued on a core that has failed or has not started: every
/// request entry point returns the failure and leaves the queue and the output
/// untouched.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::stub(Core::startup, startup_unused)]
#[kani::unwind(6)]
fn enqueue_after_failure_errors() {
    let mut core = ready_core();
    let before = core.next_statement;
    core.on_eof();
    let out = core.outbuf.len();
    let tag: u8 = kani::any();
    refused(core.enqueue(kind_of(tag)));
    refused(core.send_simple("select 1", false));
    refused(core.send_prepare("select 1", &[]));
    assert!(core.ops.is_empty());
    assert!(core.outbuf.len() == out);
    assert!(core.next_statement == before + 1); // the statement name is spent, nothing else
    let statement = Statement(Rc::new(StatementInner {
        name: String::from("s0"),
        params: Vec::new(),
        columns: columns(0),
        closers: core.closers.clone(),
    }));
    refused(core.send_execute(&statement, &[]));
    assert!(core.ops.is_empty());
    // after failure the first error stays the reported one: feeding is a no-op
    let (data, len) = symbolic();
    let inbuf = core.inbuf.len();
    core.feed(&data[..len]);
    assert!(core.inbuf.len() == inbuf);
    assert!(core.ops.is_empty());
    leak((core, statement));
}

#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::unwind(6)]
fn enqueue_before_ready_errors() {
    let mut core = Core::new(&config(None));
    let tag: u8 = kani::any();
    refused(core.enqueue(kind_of(tag)));
    assert!(core.ops.is_empty());
    leak(core);
}

/// A request is queued behind the ones in flight, never ahead, and queuing one
/// puts its bytes (not another request's) in the output buffer.
#[kani::proof]
#[kani::stub(std::hash::RandomState::new, fixed_random_state)]
#[kani::unwind(6)]
fn enqueue_appends_in_order() {
    let mut core = ready_core();
    let first = core.enqueue(OpKind::Prepare).ok().unwrap();
    let second = core.enqueue(OpKind::Simple { collect: false }).ok().unwrap();
    assert!(core.ops.len() == 2);
    assert!(Rc::ptr_eq(core.ops.front().unwrap(), &first));
    assert!(Rc::ptr_eq(core.ops.back().unwrap(), &second));
    assert!(!first.borrow().done && !second.borrow().done);
    leak((core, first, second));
}

// -- envelopes and error rendering -------------------------------------------------------------

#[kani::proof]
#[kani::unwind(14)]
fn push_u64_is_the_decimal_form() {
    // eight digits: the loop's two-digits-at-a-time steps and the final one- or
    // two-digit tail; larger values are the concrete cases of `push_u64_extremes`
    let n: u64 = kani::any();
    kani::assume(n < 100_000_000);
    let mut out = Vec::new();
    crate::wire::push_u64(&mut out, n);
    assert!(!out.is_empty() && out.len() <= 8);
    let mut back: u64 = 0;
    for &b in &out {
        assert!(b.is_ascii_digit());
        back = back * 10 + u64::from(b - b'0');
    }
    assert!(back == n);
    assert!(out[0] != b'0' || out.len() == 1);
    leak(out);
}

#[kani::proof]
#[kani::unwind(24)]
fn push_u64_extremes() {
    for n in [100_000_000, 999_999_999_999, 10_000_000_000_000_000_000, u64::MAX] {
        let mut out = Vec::new();
        crate::wire::push_u64(&mut out, n);
        let mut back: u64 = 0;
        for &b in &out {
            assert!(b.is_ascii_digit());
            back = back * 10 + u64::from(b - b'0');
        }
        assert!(back == n);
        leak(out);
    }
}

#[kani::proof]
#[kani::unwind(22)]
fn push_i64_total() {
    let n: i64 = kani::any();
    let mut out = Vec::new();
    crate::wire::push_i64(&mut out, n);
    assert!((out[0] == b'-') == (n < 0));
    assert!(out.len() <= 20);
}

/// `push_str` on a string needing no escaping writes it between quotes.
#[kani::proof]
#[kani::unwind(8)]
fn push_str_plain_is_quoted_verbatim() {
    let bytes: [u8; 4] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= 4);
    let Ok(text) = std::str::from_utf8(&bytes[..len]) else {
        return;
    };
    kani::assume(text.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\'));
    let mut out = Vec::new();
    crate::wire::push_str(&mut out, text);
    assert!(out.len() == len + 2);
    assert!(out[0] == b'"' && out[len + 1] == b'"');
    assert!(&out[1..=len] == text.as_bytes());
}

/// An envelope over a statement of any (small) column set is `{"columns":[...`,
/// then the rows, closed by `finish`, and always valid UTF-8.
#[kani::proof]
#[kani::unwind(12)]
fn envelope_header_and_finish_total() {
    let ncols: usize = kani::any();
    kani::assume(ncols <= 2);
    let statement = Statement(Rc::new(StatementInner {
        name: String::from("s0"),
        params: Vec::new(),
        columns: columns(ncols),
        closers: Rc::new(RefCell::new(Vec::new())),
    }));
    let envelope = crate::wire::Envelope::with_known(&statement, 0);
    assert!(envelope.rows() == 0);
    let affected: u64 = kani::any();
    let text = envelope.finish(affected);
    assert!(text.starts_with("{\"columns\":["));
    assert!(text.ends_with('}'));
    leak((text, statement));
}
