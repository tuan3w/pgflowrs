# verification: model checking, proofs and Miri for the connection layer

What is in here and how to rerun it. Everything is read-only against the product code except
the fixes listed under "Bugs found". Build artefacts and TLC state go to `/tmp/qa/verify/`
(never `engine/target`).

| tool | what | where |
|------|------|-------|
| TLA+ / TLC | the protocol between `asyncapi._ConnState` and the engine handle | `verification/tla/` |
| Python regression tests | one real-driver test per TLC counterexample | `verification/tests/test_conn_protocol.py` |
| Kani (CBMC) | bounded proofs about `sio::Core`, `Row`, the op queue, number/envelope rendering | `engine/src/sio_proofs.rs` |
| Miri | `sio::Core` and the lifetime of the pointers `ffi_conn_*` hand out, on scripted bytes | `engine/tests/miri_scripted.rs` |

## 1. TLA+ model (`verification/tla/Conn.tla`)

One connection, one pool slot, tasks (`Tasks`) that acquire/release it and run statements or
`close()`, the asyncio transport (late callbacks after `close()`), a server (fragmenting replies),
connection drop, and the executor thread that runs `ffi_conn_finish`. Every action is one
uninterrupted stretch of event-loop code (asyncio is single threaded: the code between two `await`s
is atomic) except the worker thread. Modelled code: `exec_query`, `_settle` (wait for render /
drain / pinned result), `_after`, `_render`, `close`, `connection_lost`, `data_received`,
`CancelledError` at every `await`, and on the engine side `ffi_conn_submit/feed/eof/out/result/
finish/free`, `FfiConn.pending/result/hold/deferred` and the op queue (`pq`).

Design switches (`CONSTANTS`) select the code as shipped in v0.4.0, the fixed code, or the fixed
code with one fix removed (a seeded bug):

```sh
python3 verification/tla/run_tlc.py list
python3 verification/tla/run_tlc.py VARIANT [workers] [safety|liveness]   # TLA2TOOLS=/tmp/qa/tla2tools.jar
```

`tla2tools.jar` (from github.com/tlaplus/tlaplus releases) must be at `/tmp/qa/tla2tools.jar`, java
on PATH. `Conn.cfg` is the fixed design for a plain `java -cp tla2tools.jar tlc2.TLC -config Conn.cfg Conn.tla`.

Properties (all invariants unless marked temporal), config 2 tasks, 3 statements (the `ROLLBACK`
that `close()` sends counts), 2 cancellations, 1 connection drop:

| property | meaning |
|----------|---------|
| `InvAtMostOneInFlight` | the engine never sees a second `ffi_conn_submit` while one runs (`OverlapSubmit`); this is also "a pooled connection is never mid-statement unless the next acquirer drains it" (a connection released mid-statement is drained by the next `exec_query`, never overlapped) |
| `InvDelivery` | a result reaches the future of the statement that produced it, exactly once (`StaleDelivery`, `DoubleDelivery`), or a drain future that discards it; never `set_result` on a done future |
| `InvHandleLifetime` / `InvFreedOnce` | no engine call after `ffi_conn_free`, none with a NULL handle, no free while the render thread runs, freed exactly once |
| `InvViews` | a result view of `FfiConn.hold` still points at live memory holding its own envelope when parsed |
| `InvNoRace` | the loop thread never rewrites `deferred`/`hold` while the render thread reads them |
| `InvNoOrphan` | a future some task awaits is never replaced behind its back |
| `InvFailFast` | after the engine failed it holds no request (later statements fail at once) |
| `Liveness` (temporal) | every started statement completes with a result or an error, or is abandoned, under weak fairness of the loop callbacks, the network and the executor, including after EOF |

### Results (this machine, 10 workers)

| run | result |
|-----|--------|
| `fixed safety` | no error: 8,829,567 states generated, 2,865,147 distinct, depth 44, 10 s |
| `fixed liveness` (all invariants too) | no error: 17,659,084 generated, 5,730,281 distinct, depth 44, 9 min 28 s |

### Seeded bugs: TLC must find a counterexample for each (it does)

Counts are at the first violation with 4 workers and vary with the worker count.

| variant | removed / broken | violated | trace depth |
|---------|------------------|----------|-------------|
| `shipped` | the v0.4.0 code (all fixes off) | `InvNoOrphan` | 7 |
| `seed_no_drain` | `exec_query` without the drain | `InvAtMostOneInFlight` | 7 |
| `seed_no_drain_queue` | no drain, engine queues instead of refusing | `InvDelivery` | 9 |
| `seed_no_fut_check` | `_after` sets the result without `fut.done()` | `InvDelivery` (`SetResultOnDoneFuture`) | 8 |
| `seed_no_guard` | `data_received`/`connection_lost` do not test `handle is not None` | `InvHandleLifetime` | 6 |
| `seed_keep_handle` | `close()` frees but keeps `self.handle` | `InvHandleLifetime` | 6 |
| `seed_no_render_wait` | submit without awaiting the render thread | `InvNoRace` | 10 |
| `seed_free_while_render` | `close()` frees at once | `InvViews` | 10 |
| `seed_render_no_check` | `_render` without the `handle is None` check | `InvHandleLifetime` (NULL handle) | 10 |
| `seed_render_view` | the render thread returns a view of `hold`, not a copy | `InvViews` | 12 |
| `seed_no_pin_wait` | a new statement does not wait for another task's unparsed result | `InvViews` | 10 |
| `seed_drain_overwrite` | `_drain` replaces `self.fut` | `InvNoOrphan` | 7 |
| `seed_no_fail_inflight` | `close()` does not fail the statement awaiting its reply | `Liveness` (`-deadlock`; `TLA_STMTS=2 TLA_CANCELS=1` for speed) | 13 |

### What the model does NOT cover

* One connection and two tasks: no cross-connection effects (`_IN_FLIGHT` is a global counter that only decides whether a result is deferred; the model lets every result be deferred or not).
* Pipelines (`AsyncConnection.pipeline`, `ffi_conn_submit_pipeline`): to this model a pipeline is one statement in flight — submitted by `execute_pipeline` through the same `_settle` drain, completed by `_complete` (the tail `exec_query` shares) — so `Conn.tla` is unchanged; its protocol content (Bind/Execute pairs, one Sync, error skipping) is covered by `engine/tests/sio_scripted.rs`, `sio_core.rs`, the `pipeline_feed` fuzz harness and `pgflowrs/tests/test_pipeline.py`. TLC `fixed safety` re-run after the change: same 8,829,567 states, no error.
* The server is a fragmenting echo of "one reply per request"; protocol content (rows, errors, auth) is out of scope (Kani, the property tests and the fuzzers own that). A statement is one reply unit pair (Parse/Describe, Bind/Execute) and EOF/drop may strike anywhere.
* `uvloop`, transport write buffering/back-pressure and `pause_reading` are not modelled; the transport is "open / closed / gone".
* Cancellation is a flag that wakes one `await` once; `asyncio.shield`/`wait` semantics are encoded by hand (a cancelled `wait`/`shield` waiter leaves the awaited future alone).
* Memory safety is encoded as flags (`UAF`, `DanglingView`, ...), not by executing the engine; Miri covers the engine side.
* Liveness was run only for `fixed` (full bounds) and for the orphan seed (smaller bounds); the 9-minute liveness run was made before the `PinWait` and `CheckFut` switches (both TRUE in `fixed`) were added to the spec; the safety run after adding them explores the identical 8,829,567 states, but liveness was not re-run.
* Bounds: 2 tasks, 3 statements, 2 cancellations, 1 drop. Larger bounds were not run.

## 2. Python regression tests (`verification/tests/test_conn_protocol.py`)

Real driver, live server, forced interleavings (a `pg_sleep` statement, or protocol callbacks hooked so a
second actor runs between two steps of the first). Every test failed on the v0.4.0 driver and passes now.

```sh
cd <repo> && PGFLOWRS_LIB=engine/target/release/libsqlahydrate.so PYTHONPATH=pgflowrs/src \
  PGFLOWRS_TEST_DSN=postgresql://pgflowrs:pgflowrs@localhost:5433/<your db> /tmp/pgf20/bin/python -m pytest verification/tests -q
```

| test | TLC counterexample | v0.4.0 behaviour |
|------|--------------------|------------------|
| `test_close_fails_the_statement_in_flight` | `Liveness` | `close()` frees the handle under a task awaiting its reply: that task hangs for good |
| `test_close_in_transaction_does_not_orphan_the_statement_in_flight` | `InvNoOrphan` | `close()`'s `ROLLBACK` drain replaces `self.fut`; the statement in flight resolves the wrong future, its awaiter hangs |
| `test_close_does_not_free_the_handle_under_a_render_thread` | `InvHandleLifetime` | `ffi_conn_free` while `ffi_conn_finish` runs on the executor thread (use after free) |
| `test_close_between_deferred_delivery_and_render` | `InvHandleLifetime` (NULL) | a deferred result is delivered, `close()` clears `self.handle`, `_render` calls `ffi_conn_finish(NULL)`: **segfault** |
| `test_close_between_view_delivery_and_parse` | `InvViews` | a 256 KB+ result reaches its awaiter as a view of `FfiConn.hold`; `close()` frees it before the parse (use after free) |
| `test_new_statement_does_not_overwrite_a_result_view_still_to_be_parsed` | `InvViews` (`seed_no_pin_wait`) | connection breaks after delivery, another task's statement gets an error envelope at once and `ffi_conn_result` replaces `hold` under the first awaiter's view |

## 3. Kani (`engine/src/sio_proofs.rs`)

`sio_proofs` is a child module of `sio` (`#[cfg(kani)] #[path = "sio_proofs.rs"] mod sio_proofs;`, the only
change to existing code) so the harnesses can see `Core::state/ops`, `Row::ranges`, `OpKind`.
Kani 0.68 / CBMC 6.11 (`cargo install --locked kani-verifier && cargo kani setup`, ~0.5 GB in `~/.kani`).

```sh
cd engine && export CARGO_TARGET_DIR=/tmp/qa/verify/target
cargo kani -Z stubbing --lib --harness <name>          # ONE harness at a time: CBMC takes GBs
cargo kani -Z stubbing --lib                           # all of them (slow)
```

Inputs are symbolic server bytes of bounded length (`N = 8` bytes, `N_ROW = 11` for DataRow proofs), so a
proof covers EVERY byte string up to that length, not longer ones. `HashMap::new`'s random seed, SCRAM's
`rand` and `Core::startup` (ready-state harnesses) are stubbed because Kani cannot translate them; the
harnesses leak `Core`/`Error` at the end because Kani's unrolled recursive drop glue of `Type`/`Kind` costs
gigabytes and proves nothing.

### Kani results (what was actually run; one harness at a time, 6 GB cap, 300 s limit)

| harness | result |
|---------|--------|
| `enqueue_appends_in_order` | VERIFIED (3 s): queued ops stay in FIFO order, none done on enqueue |
| `push_i64_total` | VERIFIED (4 s): `push_i64` total for every i64 (incl. `i64::MIN`), sign iff negative, <= 20 bytes |
| `push_u64_extremes` | VERIFIED (4 s): 100000000, 999999999999, 10^19, `u64::MAX` render as exact decimal |
| `push_u64_is_the_decimal_form` | VERIFIED (243 s) **for n < 10^8 only**: output is the decimal form, no leading zero, no overflow/OOB |
| `push_str_plain_is_quoted_verbatim` | NOT PROVEN: 7 unwinding assertions failed at `unwind(8)` (no property failure; needs a larger bound) |
| `envelope_header_and_finish_total` | NOT PROVEN: CBMC timed out (300 s) |
| `enqueue_before_ready_errors`, `fail_completes_every_op`, `enqueue_after_failure_errors` | NOT PROVEN: CBMC ran out of memory at 6 GB (unrolled recursive drop glue of `Type`/`Kind`; the harnesses leak their values but `Error`/`Op` drops inside `Core` still unroll) |
| `feed_startup_without_password`, `feed_startup_with_password`, `feed_startup_split_in_two`, `feed_ready_prepare`, `feed_ready_simple`, `feed_ready_execute_rows_stay_in_bounds`, `feed_ready_execute_no_columns`, `feed_ready_discard_then_simple`, `feed_ready_two_pipelined` | NOT PROVEN. First attempt (N=16, unwind 20, 150 s): CBMC timed out on every `feed_ready_*`; after shrinking to N=8/11 and unwind 12 they were not re-run to completion (run cut short at the end of the session). They compile under Kani (`--only-codegen`). Treat them as written-but-unverified |

So the claims "`Core::feed` never panics / `Row::get_raw` in bounds / `fail` completes every op / enqueue after
failure errors" are **not proved by Kani**; they are covered by the Miri tests, `engine/tests/sio_props.rs`
and the fuzz targets only (tested, not proved). Next steps for whoever continues: bound `Message::parse`
inputs by calling `Core::dispatch` with concrete parsed messages instead of symbolic bytes, and stub
`Drop` for `Error`/`Op` so CBMC stops unrolling `Type`.


## 4. Miri (`engine/tests/miri_scripted.rs`)

Socket-free and database-free: `sio::Core`/`Client` fed hand-scripted server bytes (whole, one byte at a
time, 7 bytes at a time; hostile length; EOF with abandoned futures) and the `ffi_conn_*` pointer contract
through `ffi_conn_open` on an unreachable DSN with scripted replies: what stays valid across which calls,
a render on a worker thread while the loop keeps feeding, every way of freeing, EOF mid-statement, a second
statement while one is in flight.

```sh
rustup toolchain install nightly --component miri rust-src     # once (+ XDG_CACHE_HOME=/tmp/... keeps the sysroot off /)
cd engine && CARGO_TARGET_DIR=/tmp/qa/verify/tgt-miri cargo +nightly miri test --test miri_scripted   # ~40-70 s
cargo test --test miri_scripted                                 # the same tests natively
```

Result: 10 tests, no undefined behaviour (Stacked Borrows, the data race detector, leak check on).
On the v0.4.0 code Miri failed `ffi_deferred_result_is_rendered_on_a_worker_thread_while_the_loop_keeps_feeding`
with a **data race / aliasing violation** (see Bugs found). The native `cargo test` run cannot tell the two
apart; only Miri can, so this is the regression test for that bug.

Not covered by Miri: the real socket paths (`ffi_conn_connect`, blocking mode), SCRAM, anything needing a server.

## Bugs found

| # | symptom | root cause | test | fix |
|---|---------|-----------|------|-----|
| 1 | a task awaiting a statement hangs forever when another task closes the connection | `close()` frees the handle without failing the statement waiting for its reply | `test_close_fails_the_statement_in_flight` | `close()` fails the awaiter (`_abort(InterfaceError)`) |
| 2 | same hang when the closing connection is in a transaction | `_drain` (via `close()`'s `ROLLBACK`) replaced `self.fut` | `..._in_transaction_does_not_orphan...` | `_settle` waits on the live future (`asyncio.wait`, never replaces a pending one) and loops |
| 3 | use after free: `ffi_conn_free` under the render thread | `close()` freed immediately | `..._under_a_render_thread` | `close()` defers the free (`_free_pending`) until no render runs and no delivered result is unparsed (`_released`) |
| 4 | segfault `ffi_conn_finish(NULL)` | `_render` read `self.handle` after `close()` cleared it | `..._between_deferred_delivery_and_render` | `_render` raises `InterfaceError` when the handle is gone |
| 5 | use after free of a result view | `close()` freed the buffer a delivered view points at | `..._between_view_delivery_and_parse` | the delivered result pins the handle (`_delivered`), released after `_parse`; render thread returns a copy (`_render_copy`) |
| 6 | a result view is overwritten under its awaiter | a second statement's at-once error envelope replaced `FfiConn.hold` | `test_new_statement_does_not_overwrite...` | `exec_query` waits until no delivered result is pending |
| 7 | data race / aliasing UB (Miri): worker `ffi_conn_finish` vs loop thread `ffi_conn_feed/out/eof/terminate` | both formed `&mut FfiConn` over the whole struct while using disjoint fields | `miri_scripted.rs::ffi_deferred_result_...` (Miri only) | those functions (and `conn_step`/`conn_status`) now take the raw pointer and project fields; `ffi_conn_finish` documents the permitted concurrent calls |

All driver fixes are in `asyncapi._ConnState` (`exec_query`, `_settle` (was `_drain`), `_released`, `_render`,
`_job_done`, `close`, `_after`, `_render_copy`); the engine fix is in `engine/src/lib.rs`.
