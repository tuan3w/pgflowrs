# Fast reads

Fast reads: `FastAsyncSession`, `FastDB` and prepared queries.

SQLAlchemy spends about 90 us a read before the driver is involved (pool checkout
and its ping and reset, `Connection` and execution context, transaction
bookkeeping). `pgflowrs.session.FastAsyncSession` is a drop-in `AsyncSession` that
skips it for reads that nothing depends on:

```python
from pgflowrs.session import FastAsyncSession
Session = async_sessionmaker(engine, class_=FastAsyncSession, expire_on_commit=False)
```

Code stays as it is (`execute`, `scalars`, `get`, `refresh`, lazy loading). While the
session has nothing on the wire and nothing to flush, a plain `SELECT` runs on a
connection of `pgflowrs.fast.FastDB`'s own pool: Core and column reads without the
greenlet bridge, ORM reads through SQLAlchemy's own loader (identity map, eager
loaders, hydration). The first write, locking read or explicit connection use makes
every later statement of that session run through SQLAlchemy, so a session never
reads around its own writes. Anything in doubt (execution options, a `do_orm_execute`
or `after_begin` listener, engine listeners the fast path cannot honour, REPEATABLE
READ) runs through SQLAlchemy untouched. Measured per operation (fresh session, point
read, one process): a column read takes about 40% less time than the stock session,
`session.get` about 33% less, `select(Model)` about 14% less. On a production application's API (real
endpoints, one worker) it made no measurable difference to the heavy endpoints, whose
time is statements and ORM work, not session overhead. Differences and opt-outs are
listed in the `pgflowrs.session` docstring.

`FastDB` can also be used directly for reads that need no session:

```python
from pgflowrs.fast import FastDB

db = FastDB.from_engine(aeng)                 # same URL, dialect and types
rows = (await db.execute(select(Item).where(Item.id == 42))).all()
```

For a statement that runs over and over (a primary key lookup, a list page, the child
query of a loop) `pgflowrs.prepared` skips the rest of SQLAlchemy as well: the statement
is compiled once, and a call neither builds a statement, nor its cache key, nor a
`Result` or `Row`:

```python
from sqlalchemy import bindparam, func, select
from sqlalchemy.dialects.postgresql import ARRAY
from pgflowrs.prepared import prepare

by_id = prepare(db, select(Item).where(Item.id == bindparam("id")))   # or prepare(engine, ...)
by_ids = prepare(db, select(Item).where(Item.id == func.any(bindparam("ids", type_=ARRAY(Integer)))))

item = await by_id.one_or_none(id=42)       # a namedtuple record: item.id, item.name, ...
items = await by_ids.all(ids=[1, 2, 3])     # also first, one, scalar, scalars, mappings
```

Records are stateless (`select(Model)` returns the model's columns; no `InstanceState`,
no identity map, readable by pydantic's `from_attributes`), values are the ones
SQLAlchemy's type processors give (enum, uuid, numeric, json, arrays, timestamptz).
Reads only, like `FastDB`; engine event listeners are not replayed; an expanding `in_()`
raises at prepare time (use `= ANY(:ids)`). Per operation, wall microseconds on one
machine (point = 3 or 17 columns by primary key, list = 20 or 100 rows of 17 columns):
raw driver 36 / 46 / 108 / 227, prepared 38 / 49 / 121 / 262, `FastDB` 88 / 108 /
224 / 362, stock `AsyncSession` 238 / 303 / 453 / 714. Details in the module docstring.
