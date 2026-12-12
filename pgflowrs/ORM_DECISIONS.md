# ORM decisions (what the contract leaves open)

What `pgflowrs.orm` does where its contract (the facade methods and their semantics, see the
package docstring) leaves a choice. `tests/test_orm.py` and `tests/test_orm_contract.py` pin each
line. One line per decision.

## Reads
- `find` / `find_json` are `ORDER BY <order_by>` and then the primary key (appended when the keys do not already cover it), also when `order_by` is None. Results are deterministic and `limit` / `offset` page stably.
- To-many (and any) loaded relationship rows: the relationship's `order_by`, then the target's primary key; a relationship without `order_by` is ordered by the primary key.
- Equality with `None` is `IS NULL`; `("ne", None)` is `IS NOT NULL`; `("ne", v)` is SQL `<>` (NULLs excluded); `("in", [])` matches no row; `("isnull", flag)`: `flag` truthy is `IS NULL`.
- A tuple in `where` is always the `(op, value)` form (a list is a plain value: array equality); a tuple of any other length or an unknown op raises `ValueError`.
- `columns` given: the records have only those fields, `load` is ignored (nothing is loaded). `columns` is `ValueError` for a string.
- `get(Model, pk, columns=None, load=None)` accepts the two optional keywords (a superset of the contract). A 1-tuple is accepted for a single-column key; a composite key needs a tuple/list of the right length, else `ValueError`.
- `order_by` may be one string; `limit` / `offset` must be non-negative `int` (not bool), else `ValueError`; they are bound as bigint (PostgreSQL's type of both).
- `load` together with `offset` works (parent keys picked by a subquery); `load` ordering/limit as for `find`.
- Record keys are column names; a mapping whose attribute name differs from the column name raises `OrmError`. A column whose name is not an identifier / starts with `_` is readable by position only.
- Records are namedtuples (class named after the model, one class per result shape); `_asdict()` nests loaded relationships as dicts / lists of dicts.

## Writes
- An int outside int8 (a `where` / key / written value) travels as its digits: a column of type int8 or smaller is refused by the server (`OrmError`), a numeric column takes it. It is never clamped to the extreme row.
- `insert_many` builds the statement of every key-set group before it sends the first: an unknown column in a later group is a `ValueError` and nothing was sent.
- `insert(Model, values)`: `RETURNING` every table column; omitted columns take their SERVER default. Python-side defaults (`default=`, `onupdate=`) are NOT applied.
- `insert_many`: rows with one key set go in one multi-row statement (chunked at 60000 bind parameters, one transaction when more than one chunk); rows with different key sets are grouped by key set and run in ONE transaction; an empty list returns 0 without a statement; `{}` rows insert `DEFAULT VALUES` one by one. Returns the row count.
- `update(Model, pk, {})` returns `get(pk)` (no statement `UPDATE`); `update_where(Model, where, {})` returns the number of matching rows; `update_where` with empty/None `where` updates every row.
- `delete` returns whether a row was deleted.
- Unknown column in `values` / `changes` / `where`: `ValueError`, before anything is sent.

## Errors and transactions
- A call on a closed `Orm`, or one waiting for a connection while it closes, raises `OrmError`.
- Constraint violations (SQLSTATE class 23) are `IntegrityError`; every other database error is `OrmError`; both chain the driver error as `__cause__`.
- The Orm is in autocommit: each call outside `transaction()` is one atomic statement (a graph read is one pipelined flight).
- `transaction()`: connection pinned, BEGIN rides in the first statement; commit on a clean exit, rollback on any exception (also `BaseException`/cancellation); after a database error inside it the transaction is aborted as in PostgreSQL (the next statement raises `OrmError`, leaving the block normally commits = rolls back). A connection whose commit/rollback could not be completed is dropped, never reused. No nested transactions (`tx.transaction()` raises `OrmError`). Statements of one transaction are serialised by a lock. The block is lazy: plain SELECTs run outside any block until the first statement that is not one, and that statement carries the `BEGIN` (a block that only read sends no `BEGIN`/`COMMIT`; deviation: a read that fails before the first write does not abort the block). Inside the open block the engine prepares a parameterised statement it has not prepared on the connection behind a `SAVEPOINT` (the savepoint goes out in the Parse's flight; releasing it once prepared costs one round trip, paid the first time a text is prepared on the connection) so that a failed type inference is undone with `ROLLBACK TO SAVEPOINT` and never with a `ROLLBACK` that would discard the block's writes.
- An `Orm` binds to the event loop it is first used on (its pool is created in `Orm(engine)`, connections lazily); `await orm.close()` closes them. Max connections = the engine's `pool.size()` (default 10 when it has none).

## What the differential checks assume where the contract is silent
- Oracle = SQLAlchemy ORM + psycopg2 (session TimeZone UTC). Records are compared by `_asdict()` AND attribute access, with exact types (bool is not int, Decimal compared by its text, aware vs naive datetimes); `find_json` compared after `json.loads` (int == float of equal value is accepted there, bool/str/None are not interchangeable).
- `find` without `order_by` and without `limit`/`offset`: rows compared sorted by primary key (order unspecified). With `limit`/`offset` the check always passes a total order (`order_by` + the whole primary key). `ORDER BY col DESC` is PostgreSQL's default (NULLs first); `ASC` NULLs last.
- Values in `where` / `insert` / `update` are the Python values SQLAlchemy's column types accept (Enum member, uuid.UUID, Decimal, aware datetime, date, time, dict/list for JSONB, list for ARRAY). Not tested: `where={col: None}`, JSON `None` (SQL NULL vs JSON null), `update(pk, {})`, mixed key sets in `insert_many` rows, `columns` together with `load`, nested `transaction()`, use of a `tx` after its block.
- Tested: `("in", [])` -> no rows; `("ne", v)` excludes NULL rows; a 3000-value `in`; `insert_many` of 4200 rows x 17 columns (more than 65535 bind parameters); `insert_many([]) == 0`; `ValueError` (before anything is sent, `Orm` still usable) for an unknown column in where/order_by/columns/changes/values/insert_many rows, unknown operator, unknown relationship (also a column name given as relationship, and nested unknown) in find/find_json/count/update/update_where/insert/insert_many.
- Atomicity outside `transaction()`: a failing `insert_many` / `update_where` leaves no partial effect; a cancelled operation leaves all-or-nothing effect; operations that returned before a cancel are durable.
- Transactions: exception types propagate unchanged; 40 concurrent transactions on a pool of 8 must not deadlock (an operation of a transaction never needs a second pool connection); a commit by another connection is visible to the next statement of an open transaction (READ COMMITTED).
- Cancellation: tasks cancelled at random moments (wait_for with tiny timeouts, cancel after 0..N loop turns or 0..5 ms) may only end in `CancelledError`/`TimeoutError` (or the body's own exception); afterwards every backend of the database must be `idle` within 10 s (no idle-in-transaction, no running statement), peak backends <= engine pool size + 2 (pool 8 in the check, 10 in the bench), and later reads (64 gathered gets with distinct keys, repeated finds/counts/find_json) return exactly their own rows.
- Check engine: `create_async_engine("postgresql+pgflowrs_async://...", pool_size=8, max_overflow=0)`, `Orm(engine)` created inside the running loop; the check calls `aclose()`/`close()`/`dispose()` on the Orm when one exists, then `engine.dispose()`.
- Timezones: values read through the Orm must equal (as instants) what SQLAlchemy returns; `find_json` timestamps are compared as exact `isoformat()` strings of the oracle value in UTC.
