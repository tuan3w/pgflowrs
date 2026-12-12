# Internals

How the engine gets its speed, its layout, building from source, running the tests, the conformance corpus and the optional native record builder.

## How it is fast

The speed is architectural, not a re-implementation of a library: the driver
binds parameters in PostgreSQL's binary encoding, caches prepared statements per
connection, and — in batch mode — reuses one connection and one warm schema and
collapses `BEGIN + all INSERTs` into a single simple-query round-trip.

The batch engine's wins, each measured in isolation (see [WRITEUP.md](../WRITEUP.md)):

| lever | gain |
|-------|------|
| shared tables — create once per batch, reuse via `ROLLBACK` isolation | 7.0x → 18.6x |
| folded seed — `BEGIN` + all `INSERT`s as one simple-query round-trip | 18.6x → 25.3x |
| `synchronous_commit=off` for the scratch schema | 25.3x → 37.8x |
| lazy savepoints — reads skip them | keeps per-op error isolation |

The driver path adds a per-connection **prepared-statement cache** (a hit is
Bind/Execute only, no Parse/Describe round-trip), cleared on DDL.

## Layout

```
engine/                 the Rust crate (lib + bin) and its conformance harness
  src/                  canon.rs, scenario.rs, sql.rs, lib.rs, sio.rs, wire.rs, jsonout.rs, main.rs
  corpus/               dev (26) + held (14) conformance scenarios
  oracle_results/       the frozen oracle outputs (byte-parity contract)
  check.py              correctness gate (byte-for-byte vs oracle)
  metric.py             throughput score (scenarios/s, dev split)
  ext/, build_ext.sh    a CPython C extension over the ffi_* ABI (free-threaded 3.14)
pgflowrs/               the Python package
  src/pgflowrs/         dbapi (PEP 249), asyncapi, sqlalchemy_pgflowrs (dialect), prepared, graph,
                        orm/ (the ORM facade), _decode, Batch, _lib
tools/                  driver and ORM benchmarks + DBAPI fuzz/chaos harnesses
```

## Build from source

```sh
cd engine
cargo build --release                       # bin + cdylib (libsqlahydrate.so)
cp target/release/libsqlahydrate.so ../pgflowrs/src/pgflowrs/
./build_ext.sh python3.14t                  # optional: CPython C extension
```

The C extension exists because free-threaded CPython 3.14 cannot be targeted by
PyO3; it is hand-written C over the engine's stable `ffi_*` C ABI.

## Test

```sh
# correctness + throughput (needs a PostgreSQL with the conformance corpus)
cd engine
python3 check.py <result.json> . <out.json> dev     # byte-for-byte vs oracle
python3 metric.py . <out.json> dev 7                # scenarios/s

# Python binding (needs PGFLOWRS_TEST_DSN pointing at a real database)
cd ../pgflowrs
uv sync --group test
PGFLOWRS_TEST_DSN=postgresql://user:pass@host/db python3 -m pytest tests/ -q
```

The DBAPI suite runs against a real PostgreSQL; `test_conformance_psycopg2.py`
compares every statement through psycopg2 and pgflowrs and skips cleanly without
psycopg2.

## Conformance corpus (scenario-mode throughput)

| tree | dev scenarios/s | held scenarios/s |
|------|-----------------|------------------|
| SQLAlchemy oracle | ~18.6 | ~26.7 |
| stock (pristine batch) | 369 | 446 |
| **pgflowrs (kept)** | **462** | **494** |

Interleaved against the pristine baseline (8 rounds, best-of-7 dev / best-of-5
held, winner's-curse check): **dev 1.17x (sd 0.24), held 1.10x (sd 0.12)**.
Against the oracle on dev that is ~26x. This machine carries background load
(an EDR agent), so absolute scenarios/s drift between sessions and the ratios
are the honest numbers; the held-out ratio is lower than dev's, as expected —
the held corpus has different shapes, and it is the generality judge.

## Optional native record builder (experimental, off by default)

Wheels built on Linux x86-64 carry `pgflowrs/pgflowrs_native.abi3.so` (crate `engine/pyext`, one abi3 binary for CPython 3.10+).
**It is opt-in and experimental: nothing loads it unless you set `PGFLOWRS_NATIVE`.** In a real-application test (HTTP endpoints of a
production service on `pgflowrs.orm`) it was neutral: equal on the heavy endpoints, a little slower on endpoints that return a few small
rows (about 0.75x to 0.9x requests a second there, 1.35x more client CPU on tiny results), so the pure-Python decoders are the default.
`PGFLOWRS_NATIVE=1` (or `auto`) loads the packaged extension if it is there and its start-up layout check passes;
`PGFLOWRS_NATIVE=/path/to/pgflowrs_native.abi3.so` loads another build; unset, `0`, `off`, `false` or `no` never load it
(read at import). Enabled, it parses the engine's reply and builds the records of `pgflowrs.orm` and prepared queries directly
(UUID, Decimal, dates, timestamps, floats, enums), writing into CPython objects; anything it does not take is read by the pure-Python
decoders, so results are the same either way (other platforms, free-threaded builds, non-CPython interpreters and an interpreter whose
layouts the check does not recognise always use the pure-Python path). `pgflowrs._native.available()` / `unavailable_reason()` say what
is in use. Build it with `tools/build_native.sh`.
