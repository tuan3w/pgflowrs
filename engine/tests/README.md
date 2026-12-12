# Engine QA tooling

Tests and tools for the sans-IO connection layer (`src/sio.rs`, the `ffi_conn_*`
part of `src/lib.rs`, `src/wire.rs`). Everything below runs from `engine/`.
Build artefacts go in a scratch target directory so the shared release target
(`engine/target` -> `/tmp/pfperf/release-target`) is never touched:

```sh
export CARGO_TARGET_DIR=/tmp/qa/rustqa/target          # any scratch dir
export CARGO_PROFILE_DEV_DEBUG=0                       # keeps the debug target ~3x smaller
export PGFLOWRS_TEST_DSN=postgresql://pgflowrs:pgflowrs@localhost:5433/qa_rust   # a database you own
```

## Integration tests (`cargo test`)

| file | needs a server | what |
|------|----------------|------|
| `tests/sio_core.rs` | yes (`PGFLOWRS_TEST_DSN`) | `Core`/`Client` over a blocking `TcpStream`: SCRAM, wrong password, error mapping (`Error::detail()` text), prepare/types via `pg_type`, NULLs, large rows, pipelining, abandoned futures, Close batching, transactions, server-side terminate (idle and busy), byte-at-a-time and random-chunk delivery; `Client::query_pipeline` (one Sync for a whole pipeline, the first error skipping the rest and rolling an implicit transaction back, a deferred constraint failing at the Sync, abandoned and killed pipelines) |
| `tests/ffi_conn.rs` | yes | the public `ffi_conn_*` C functions (`ffi_conn_submit_pipeline` too: envelopes equal the single-statement ones, one prepare per distinct statement then one flight, errors in place, refused statements, `begin`, split invariance, EOF): blocking mode (`connect`/`exec_query`/`exec_many`) and caller-owned-socket mode (`open`/`feed`/`out`/`submit`/`result`/`finish`/`eof`/`terminate`), defer flag boundaries, EOF envelopes, split-invariance of envelopes. Through a recording TCP proxy (`common::Proxy`) it also pins *which statements get prepared*: executemany's multi-row text and `unnest` form (every supported type, 7/8 rows, 64/65 columns, what disqualifies a statement), statement-cache hits and DDL invalidation, the 42P18/null retry ladder with its ROLLBACKs, re-preparing a number or bool that met a text placeholder; plus byte-exact JSON/date/time/numeric cells |
| `tests/sio_scripted.rs` | no | `Core` against a hand-scripted backend: cleartext/MD5 byte-exact responses, SASL failure modes, `require_auth` (parsing as libpq reads it; every offered method against every policy, whole and byte by byte: accepted ones answered as usual, refused ones fail with an authentication error with no SQLSTATE and nothing sent; a SCRAM exchange ended by `AuthenticationOk` is refused), malformed/hostile messages, legal-order rules per request kind; pipelines (`BEBE..S` on the wire, replies matched in order, error skipping, commit error at the Sync, EOF, unbindable statements queue nothing, abandonment, Close batches in front) |
| `tests/ffi_auth.rs` | no | connect failures and `require_auth` through the C interface against a scripted backend: the server's ErrorResponse fields (SQLSTATE, severity, primary message, detail, hint) in `ffi_conn_failure` and in the `*err` envelope of `ffi_conn_connect` / `ffi_conn_open` (28P01, 3D000, 28000, 53300; none for a closed socket, a refused connection or an invalid option), the `["require_auth", v]` connection option (accepted methods answered as usual, anything else refused with no byte sent: on a real socket the backend reads EOF, never the password), invalid values refused at open |
| `tests/txn_block_scripted.rs` | no | the `ffi_conn_*` functions against a scripted PostgreSQL that models the transaction status and savepoints: inside a block a failed inference is undone with `ROLLBACK TO SAVEPOINT` (never `ROLLBACK`), the savepoint is released, the block opened by the first flight's own `BEGIN` (`P B E` with no Sync, or the simple `BEGIN` of a pipeline) is guarded too and its ReadyForQuery status is tracked, a pipeline prepares behind one savepoint, any other failure leaves the block aborted, outside a block the recovery is unchanged |
| `tests/sio_props.rs` | no | proptest: generated legal backend transcripts (startup, Parse/Describe, Bind/Execute, simple Query, pg_type lookups, Close batches, pipelined pairs, noise messages) must give the modelled outcome under whole/byte-at-a-time/random splits; mutated and garbage byte streams never panic and never leave a request pending after EOF |
| `tests/sio_independent.rs` | no | `Core::send_independent` / `Client::query_independent` against a hand-scripted backend: the wire is `BES BES ..` (a Sync per statement, none at the end), every statement ends at its own ReadyForQuery, an ErrorResponse (or a failing commit after the CommandComplete) of statement *k* leaves the others alone, replies matched in order under every split, an unbindable statement queues nothing and carries its index (the Close batch flushed ahead of it stays), a core that is not ready refuses, abandonment mid-flight keeps the next request aligned, EOF fails the unconfirmed statements, interleaving with pipelines and simple requests, a random message soup never panics |
| `tests/ffi_io.rs` | scripted + some `need_db!` | the one-call entries `ffi_conn_submit_io` / `ffi_conn_feed_io` (+ pipeline / independent): the `io` array (`io[0..1]` unsent bytes, `io[2]` length, `io[3]` pointer or 0 when copied to `io[4]`/`io[5]`, `io[6]` known signature), `ST_DEFERRED`, `fd < 0` writes nothing, a real socketpair with a tiny `SO_SNDBUF` (partial write: no byte lost or repeated, bytes handed back stay valid until the next call; unusable descriptors), `{"sig":N,"rows":[` envelopes (`Envelope::with_known`: no sig without a known one, full columns on a mismatch, none for a statement without columns, the signature changes with a name / type OID / order, in [2, 2^62)), independent flights against a server (each statement its own transaction), flights of 30+ distinct statements |
| `tests/ffi_json.rs` | scripted + some `need_db!` | `find_json`: `ffi_conn_submit_json*` / `ffi_conn_submit_pipeline_json*` over hand-built RowDescription / DataRow bytes: every supported type (with the envelope path as the reference), numeric display scales, the unsupported markers (intervals, bytea, infinite / out-of-range dates, 24:00 time, ranges, malformed cells), relationships (one-to-many, to-one with duplicate keys, three levels, composite and mixed-width keys), flight errors, spec validation (bad JSON, child before parent, wrong length, positions out of range, the 256-entry spec cache), crafted specs that must not abort the process (run in a child process by `probe`) |
| `tests/jsonout_random.rs` | no | seeded random specs and rows against a model of the contract; random DataRow bytes (well-typed, mutated, truncated, wrong counts, absurd lengths) must give a JSON array, the marker or an error envelope, identically through every entry and split |
| `tests/ffi_script/mod.rs` | - | helper of the three files above: `FakeServer` (a scripted backend answering Parse / Describe / Bind / Execute / Sync / Close / simple Query), `Conn` (drives an `ffi_conn_open` handle through the plain or the combined entries), `enc` (binary wire forms), `probe` (re-runs a test in a child process so a crash is a failure, not the end of the run) |
| `tests/sio_begin.rs` | no | `Client::begin_unsynced` / `finish_begin` against a scripted backend: the BEGIN of a transaction rides in the first statement's flight (`PBE` + `BES`, one Sync); a statement refused before the wire (finish_begin sends the Sync and waits for its ReadyForQuery), a cancelled first statement (before / after it went out, half way through its rows), EOF between the BEGIN and its statement, a failing BEGIN (the statement behind it gets no rows), a failing first statement then ROLLBACK (`I` / `T` / `E` status), a Sync-only flight (cut at every byte), two BEGINs in a row; every case ends with a next statement answered with its own reply |
| `tests/ffi_begin.rs` | no | the `begin` flag through the C interface in plain and combined mode against `FakeServer`: the flight shapes (`PBEPDSBES`, cached `PBEBES`, the savepoint-guarded re-prepare `PBEQPDSQ`), a failing / refused statement, EOF before and after the BEGIN's answer, an abandoned first statement, a pipeline with `begin`; `ffi_conn_txn_status` |
| `tests/ffi_columnar.rs` | no | columnar replies (`COLUMNAR` in the `known` word): `"cols"` equals the transposed rows for every cell kind (NULLs, escapes), the threshold exactly, the byte-exact envelope, matching signature, empty result, no-columns statement, an error after some rows, fed in pieces, small result buffer, deferred render, hostile `known` words, EOF mid-reply |
| `tests/fuzz_replay.rs` | no | replays `fuzz/regressions/**` (fixed crashers) and `fuzz/corpus/**` through the fuzz harnesses (`core_feed`, `ffi_feed`, `pipeline_feed`, `jsonout_feed`, `unnest_encode`), plus deterministic random inputs (and 30 000 mutations of the `unnest_encode` seeds) |
| `tests/alloc_bound.rs` | no | a global allocator records the largest single allocation: a header that *claims* a huge length must not make `Core` allocate it (found by cargo-fuzz) |
| `tests/fuzz_seeds.rs` | yes | `#[ignore]`: regenerates the fuzz seed corpus from real server transcripts |

```sh
cargo test                                   # everything; server tests are skipped with a message when PGFLOWRS_TEST_DSN is unset
cargo test --test sio_props                  # properties only (no server)
PROPTEST_CASES=20000 cargo test --release --test sio_props   # more cases
```

### MD5 / cleartext authentication against a real server

The shared test server only asks for SCRAM. `tests/auth_server.sh` starts a
throwaway `postgres:17-alpine` container on 127.0.0.1:55442 with roles that use
MD5, cleartext, SCRAM and trust; the matching tests skip themselves without it.

```sh
tests/auth_server.sh start && export PGFLOWRS_TEST_AUTH_PORT=55442
cargo test --test sio_core auth
tests/auth_server.sh stop
```

`PGFLOWRS_TEST_AUTH_IMAGE` picks another image with the stock postgres entrypoint
(e.g. `my-postgres:latest`) when `postgres:17-alpine` is not pulled.
MD5 and cleartext are also covered byte-for-byte without any server in `sio_scripted.rs`.
`require_auth` against every method of that server (accepted, and refused with no `p` message on the wire) is in
`sio_core.rs` (`require_auth_against_every_method_a_real_server_asks_for`, `a_refused_method_leaves_no_password_message_on_the_wire`).

## Fuzzing (cargo-fuzz, nightly)

Targets (`fuzz/fuzz_targets`, harness in `fuzz/src/harness.rs`): input byte 0 selects
the scenario, byte 1 the chunking of the "server" bytes, the rest is what the server sends.

* `pipeline_feed`: a pipeline of 1-4 statements (with Close batch, abandoned, or through `ffi_conn_submit_pipeline`)
  fed arbitrary server bytes; every run must end finished after EOF, with a JSON envelope on the C interface.
* `core_feed`: `sio::Core` in startup (with/without password) and ready state with a queued
  simple / prepare / execute / pipelined / Close-batch request, fed in arbitrary chunks, then EOF.
* `jsonout_feed`: `find_json` through `ffi_conn_submit_json` / `ffi_conn_submit_pipeline_json` (separate or `_io` entries)
  for six spec shapes (single node, root + one-to-many, root + to-one, three levels, composite keys, a fan) and six column
  type sets: hand-framed rows of random cells (well-typed, mutated, truncated, NULL, claimed lengths that are not there,
  wrong cell counts, raw bytes) in random chunks, then EOF. Every run must end with an array that parses as JSON (`NaN` /
  `Infinity` read as Python reads them), the unsupported marker or an error envelope.
* `ffi_feed`: the same through `ffi_conn_open/feed/out/submit/result/finish/eof` for eight
  statement shapes (typed select, many rows, executemany multi-row and unnest, enum param
  with `pg_type` lookups, null param fallback, DDL, tx control) with the begin/defer flags.
  Every run must end with a JSON envelope.

```sh
cargo install cargo-fuzz --locked            # once
tests/auth_server.sh start >/dev/null 2>&1 || true   # (not needed for fuzzing)
PGFLOWRS_TEST_DSN=... cargo test --test fuzz_seeds -- --ignored   # (re)build seeds from real transcripts
cargo +nightly fuzz run core_feed --target-dir /tmp/qa/rustqa/fuzz-target -- -max_len=65536 -timeout=10 -max_total_time=600
cargo +nightly fuzz run ffi_feed  --target-dir /tmp/qa/rustqa/fuzz-target -- -max_len=65536 -timeout=10 -max_total_time=600
cargo +nightly fuzz run jsonout_feed --target-dir /tmp/qa/rustqa/fuzz-target -- -max_len=65536 -timeout=10 -max_total_time=600
cargo +nightly fuzz cmin core_feed --target-dir /tmp/qa/rustqa/fuzz-target   # shrink the corpus
```

A crash lands in `fuzz/artifacts/<target>/`; minimise it (`cargo fuzz tmin`), fix the bug, and
copy the minimised input to `fuzz/regressions/<target>/` so `cargo test --test fuzz_replay` keeps it fixed.

## Mutation testing (cargo-mutants)

```sh
cargo install cargo-mutants --locked
```

`.cargo/mutants.toml` limits the run to `src/sio.rs`, `src/wire.rs` and `src/lib.rs`, minus the scenario
`Batch` engine, the `ffi_batch_*` functions and the column hydrators in `lib.rs` (outside the connection
layer; the Python suite owns them). Survivors are triaged in `tests/MUTANTS.md`.

Use the sharded runner rather than `--jobs`: with `--jobs N` and a shared `CARGO_TARGET_DIR` every job's copy
of the crate builds to the same artefact names, the jobs overwrite each other's test binaries, and results
(survivors included) are meaningless.

```sh
export PGFLOWRS_TEST_DSN=postgresql://pgflowrs:pgflowrs@localhost:5433/qa_rust PGFLOWRS_TEST_AUTH_PORT=55442
tests/run_mutants.sh 3 /tmp/qa/rustqa/mut                       # all mutants, 3 shards, ~25 min; prints the score
tests/run_mutants.sh 2 /tmp/qa/rustqa/mut -F prepare_fitting    # only mutants whose name matches
rm -rf /tmp/qa/rustqa/mut                                        # ~150 MB per shard
```

The mutant list comes from `.cargo/mutants.toml` (`examine_globs` + `exclude_re`). A `TIMEOUT` outcome is a
detected mutant (the suite hangs on it, e.g. an infinite loop); `unviable` ones do not compile.
