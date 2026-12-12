# asyncio driver

The asyncio driver (`pgflowrs.asyncapi`): the pool acquire timeout, one-shot reads, pipelining and rows straight to JSON.

## Pool acquire timeout

`create_pool(..., acquire_timeout=seconds)` bounds how long `acquire()` waits when all
`max_size` connections are in use (default `None`: wait without limit, as before); on timeout
it raises `pgflowrs.asyncapi.PoolTimeoutError`, a `TimeoutError`, and the pool is unchanged. The
ORM facade and `FastDB`, which build their pool from a SQLAlchemy engine, use the engine's
`pool_timeout` (SQLAlchemy's own default is 30 s).

## One-shot reads (`fetch`, `fetchrow`, `fetchval`)

A request that only needs the rows of one statement does not need a lease, a cursor and a
`fetchall()`:

```python
rows = await pool.fetch("SELECT id, name FROM users WHERE org = %s", [org])   # list of rows
row = await pool.fetchrow("SELECT id, name FROM users WHERE id = %s", [uid])  # first row or None
n = await pool.fetchval("SELECT count(*) FROM users")                         # first column of the first row, or None
```

`conn.fetch`, `conn.fetchrow` and `conn.fetchval` do the same on a connection you already hold.

- The rows are exactly what `await cursor.fetchall()` returns after `cursor.execute(sql, params)`: same
  values, same Python types, same placeholders (`%s`, `%(name)s`), same exceptions. `fetchrow` converts
  only the first row.
- Each call is a statement of its own: no `BEGIN` is sent for it, so it is committed when it returns, whatever
  the pool's `autocommit` or `lazy_begin` (an `INSERT ... RETURNING` through `pool.fetch` is not rolled back
  when the connection goes back). On a connection that holds a transaction block, `conn.fetch` joins it and
  sees its writes, and an error in it aborts the block as for a cursor. A connection with `readonly` set that
  is not in autocommit still opens its `READ ONLY` block, so the guarantee holds.
- `pool.fetch` acquires an idle connection (or waits for one, up to `acquire_timeout`) and releases it on
  every outcome. A failing statement leaves the connection clean; a cancelled call gives its slot back and
  the pool stays within `max_size`. A closed pool raises `InterfaceError("pool is closed")`.
- A statement that leaves a block open (`pool.fetch("BEGIN")`) is rolled back by the release.
- One statement per call and one connection per call; for several statements in one round trip use
  `pipeline`, for engine-rendered JSON `fetch_json`.

## Pipelining (asyncio driver)

Several statements can go to the server back to back and be answered after **one**
round trip (PostgreSQL's pipeline mode: each statement's Bind/Execute, then a single
Sync):

```python
results = await conn.pipeline([
    ("SELECT id, name FROM child WHERE parent_id = %s", (1,)),
    ("SELECT id, name FROM child WHERE parent_id = %s", (2,)),
    ("UPDATE parent SET seen = true WHERE id = %s", (3,)),
])
results[0].rows, results[0].description, results[2].rowcount

async with conn.pipeline() as p:        # the block form: results fill in when it exits
    first = p.execute("SELECT 1")
    second = p.execute("SELECT %s::int", (2,))
print(first.rows, second.rows)
```

Each result has what a cursor holds after `execute` + `fetchall` (`description`,
`rows` decoded the same way, `rowcount`) and `error`. The semantics are the server's:

- Statements run in order; the first failure ends the pipeline and the statements
  behind it do not run (`PipelineAborted`). The failing statement's own exception
  (`IntegrityError`, ...) is raised once every result is in, with `exc.results`
  attached; `pipeline(..., raise_on_error=False)` returns the results instead.
- Outside a transaction (autocommit, or `lazy_begin` with plain `SELECT`s) the
  pipeline is **one implicit transaction**: the single Sync commits it, so a failure
  rolls back every statement, those that returned rows included, and a deferred
  constraint failing at that commit is raised as the pipeline's error. By default
  (`autocommit=False`) the pipeline opens the connection's transaction like
  `execute` does, in the same flight; inside an open transaction it joins it, and a
  failure leaves the transaction aborted until `rollback()`.
- Statements share the connection's prepared-statement cache: the first time a
  pipeline meets a statement it costs one more round trip, for all the new statements
  together; after that a pipeline is exactly one round trip. A statement the server
  rejects at that point (syntax error, unknown table) fails the pipeline before
  anything runs.
- Transaction control (`BEGIN`, `COMMIT`, `SAVEPOINT`, ...) and DDL (`CREATE`, `DROP`,
  `ALTER`, `TRUNCATE`, `SET`, `RESET`) are refused with `NotSupportedError`: a later
  statement could not be prepared before an earlier one has run.
- Cancelling the `await`, or losing the connection, leaves nothing half done: the
  replies of a cancelled pipeline are drained and dropped before the connection's next
  statement, and a lost connection fails every statement that had no reply yet.

Measured (`tools/bench_prepared.py`, wall time per operation, median of 5 rounds,
interleaved runs): the N+1 read of 50 parents and one query per parent costs 4.2-4.4 ms
statement by statement (`raw/nplus1`) and about 1.15 ms with the 50 child queries in
one pipeline (`raw/pipelined`, two round trips); single statements are unchanged.

### Rows straight to JSON (`pipeline_json`, `fetch_json`)

When a request answers with its rows unchanged (an API that returns database rows as JSON), decoding
every cell into a Python object only to encode it again is most of the work. `pipeline_json` returns
the pipeline as finished JSON, rendered by the engine from the wire cells (the renderer behind the
ORM's `find_json`), and `fetch_json` does the same for one statement:

```python
body = await conn.pipeline_json([
    ("SELECT id, name, created FROM users WHERE id = %s", (42,)),
    ("SELECT count(*) AS n FROM orders WHERE user_id = %s", (42,)),
])
# b'[[{"id":42,"name":"ann","created":"2026-12-11T09:30:00+00:00"}],[{"n":7}]]'
rows = await pool.fetch_json("SELECT id, name FROM users ORDER BY id LIMIT 20")  # b'[{...}, ...]'
```

- The result is `bytes`: a JSON array with one array of row objects per statement; an object's keys are
  the result's column names in order. Values render as in `find_json`: ints, floats and bools natively,
  text escaped, uuid lower-case hyphenated, date / time / timestamp as `isoformat()` (`+00:00` for
  timestamptz), numeric as `str(Decimal)`, an enum as its label, JSON and JSONB as they are, arrays nested.
- Semantics are `pipeline`'s: one round trip, the same transaction rules, a failing statement raises its
  error. `Pool.pipeline_json` and `Pool.fetch_json` acquire a connection for the call.
- A result the engine cannot render (interval, bytea, range, an infinite date, ...) is rendered from the
  decoded rows instead when every statement only reads; a pipeline that writes raises
  `NotSupportedError` rather than run twice.
- The rows are not Python objects: use `pipeline` when the code needs the values.
