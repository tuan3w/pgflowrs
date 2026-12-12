# ORM facade

The ORM facade `pgflowrs.orm`, loading relationships in one round trip, and how its transactions open.

`pgflowrs.orm` is a stateless ORM over the same SQLAlchemy models: no session, identity
map, unit of work or lazy loading. Every call is one prepared statement, or one pipelined
flight for relationships; statements are built once per call *shape* and cached, records are
namedtuples, `find_json` returns the rows as JSON bytes rendered by the engine straight from
the wire cells.

```python
from sqlalchemy.ext.asyncio import create_async_engine
from pgflowrs.orm import Orm

orm = Orm(create_async_engine("postgresql+pgflowrs_async://user:pass@host/db"))

user = await orm.get(User, 42)
users = await orm.find(User, where={"active": True, "age": ("ge", 18)},
                       order_by=["-created"], limit=20, load={"orders": {"items": {}}})
body = await orm.find_json(User, limit=50)            # bytes, the same rows as a JSON array
created = await orm.insert(User, {"name": "ann"})      # RETURNING *, server defaults applied
async with orm.transaction() as tx:                   # commit on exit, rollback on an exception
    await tx.update(User, 42, {"name": "bob"})
```

`get`, `find`, `find_json`, `count`, `insert`, `insert_many`, `update`, `update_where`,
`delete` and `transaction()` are the whole surface; `IntegrityError` (an `OrmError`) is a
constraint violation. Concurrent reads of one event-loop turn share one flight on one
connection (each statement has its own `Sync`). The package docstring (`help(pgflowrs.orm)`)
is the guide: `where` operators, `load`, `find_json` value forms, transactions, errors,
semantics, what differs from SQLAlchemy and how to opt out. Per operation against the
SQLAlchemy 2.0 async ORM (`tools/bench_orm.py`, uvloop, one machine, medians of 5):

| operation | SQLAlchemy (pgflowrs dialect) wall / cpu us | SQLAlchemy (asyncpg) wall / cpu us | pgflowrs.orm wall / cpu us | speedup vs SA-pgflowrs wall | speedup vs SA-pgflowrs cpu |
|---|---|---|---|---|---|
| get_pk | 558.0 / 465.4 | 768.5 / 567.8 | 109.3 / 57.5 | 5.11x | 8.10x |
| proj_get | 492.1 / 419.4 | 710.7 / 520.3 | 102.8 / 52.1 | 4.79x | 8.06x |
| proj_list100 | 785.9 / 548.7 | 1017.4 / 648.8 | 334.0 / 115.1 | 2.35x | 4.77x |
| list20 | 668.1 / 554.5 | 916.8 / 698.7 | 211.1 / 107.9 | 3.17x | 5.14x |
| list100 | 1306.8 / 1049.1 | 1785.0 / 1488.6 | 598.4 / 328.4 | 2.18x | 3.19x |
| load1_20 | 2791.8 / 2397.6 | 3348.3 / 2906.6 | 694.6 / 441.4 | 4.02x | 5.43x |
| load3_20 | 8356.9 / 7568.3 | 9886.9 / 8839.3 | 2253.4 / 1518.8 | 3.71x | 4.98x |
| json_list100 | 2243.3 / 1920.4 | 2609.3 / 2284.1 | 415.6 / 131.8 | 5.40x | 14.57x |
| json_graph20 | 3991.5 / 3620.2 | 4533.1 / 4065.3 | 498.4 / 207.6 | 8.01x | 17.44x |
| count_where | 583.7 / 457.6 | 792.6 / 559.8 | 154.7 / 52.6 | 3.77x | 8.70x |
| insert_one | 1067.3 / 915.0 | 1146.8 / 918.6 | 170.5 / 91.8 | 6.26x | 9.97x |
| insert_many100 | 20071.9 / 14898.7 | 18208.7 / 12610.2 | 1925.4 / 1108.7 | 10.42x | 13.44x |
| update_one | 1088.9 / 875.3 | 1166.2 / 878.2 | 141.4 / 68.7 | 7.70x | 12.74x |
| transaction | 1588.6 / 1306.1 | 1641.5 / 1260.2 | 555.8 / 300.2 | 2.86x | 4.35x |
| gather16 | 6566.7 / 6566.5 | 7129.9 / 7129.9 | 692.5 / 692.5 | 9.48x | 9.48x |

Wall / client-CPU microseconds per operation, median of 5 repetitions, uvloop, cores 20-23 of a shared
machine; Python 3.13, SQLAlchemy 2.0.59, a PostgreSQL 17 container on localhost. A new `AsyncSession`
per operation on the SQLAlchemy arms; the notes of the script (`python tools/bench_orm.py --help`) list what each
operation does.

## Relationships in one round trip

`selectinload` and a lazy loop both wait for the parent rows, because the child query is
built from their keys. `pgflowrs.graph.prepare_graph` derives the child statements from
the parent *statement* instead (`WHERE child.parent_id IN (SELECT parent.id ... same
filters, same LIMIT)`), so every statement of the graph goes down one connection in one
pipelined flight and the parents and their relationships come back after one round trip:

```python
from pgflowrs.graph import prepare_graph

q = prepare_graph(
    db,                                     # a FastDB or a pgflowrs engine, as for prepare()
    select(Parent).where(Parent.active == bindparam("a")).order_by(Parent.id).limit(50),
    load={Parent.children: {Child.notes: {}}},    # nested loads: 3 statements, one flight
)
parents = await q.all(a=True)               # also first / one / one_or_none
parents[0].children[0].notes                # stateless records, attached by relationship key
```

One-to-many, many-to-one, one-to-one, many-to-many (`secondary`), composite keys,
self-referential and arbitrary nesting. The result equals `selectinload`'s for the same
statement (rows, values, child order, `[]` / `None` for nothing): the differential tests
in `tests/test_graph.py` use it as the oracle. The parent statement must be
`select(Entity)` with `where` / `order_by` / `limit` (joins, `group_by`, `distinct`,
`offset`, locks and loader options cannot be reduced to their keys and raise
`ArgumentError` at prepare time; neither does a relationship whose `primaryjoin` is more
than column equalities). Each statement is one more statement of the same implicit
transaction, so under READ COMMITTED a concurrent commit can fall between them; the
module docstring lists this and the other differences. 50 parents with their 300
children, wall microseconds per operation (`tools/bench_prepared.py`, one machine, runs
differ by up to 30%): stock ORM `selectinload` 4200-4400; raw driver, parent query then 50
child queries in a pipeline (two round trips) 1150-1650; `graph` 900-1060 in ONE flight; the
same two statements sent by hand in one pipeline, rows left undecoded, 800. With a third
table (parents, children, notes: 3 statements) `graph` takes 2000-2330 against 19200 for the
`selectinload` chain (the hand-sent 3-statement flight: 1800).

## Transactions of `pgflowrs.orm` open lazily

A transaction block opens at the first statement that is not a plain SELECT, in that statement's flight. A block that only reads
sends no `BEGIN`/`COMMIT`; a read that fails before the first write does not abort the block (PostgreSQL would). Sound under READ COMMITTED:
the session's default isolation is read once per connection and REPEATABLE READ / SERIALIZABLE keep the eager block.
