# SQLAlchemy dialect

The SQLAlchemy dialect (`postgresql+pgflowrs://` and `postgresql+pgflowrs_async://`) and the options of the async URL.

```python
from sqlalchemy import create_engine, text

# sync
eng = create_engine("postgresql+pgflowrs://user:pass@host/db")
with eng.connect() as conn:
    print(conn.execute(text("SELECT 1")).scalar())

# async — the native asyncio driver: every statement is a real await
from sqlalchemy.ext.asyncio import create_async_engine

aeng = create_async_engine("postgresql+pgflowrs_async://user:pass@host/db")
```

The dialect extends SQLAlchemy's stock `PGDialect`, so its SQL compilation,
reflection and DDL rules are unchanged; only the DBAPI surface is replaced. The
async driver is registered at import time, so no entry-point rebuild is needed.
The async engine drives `pgflowrs.asyncapi`, the native asyncio driver: each
statement is a request the sans-IO protocol core queues and the event loop's
own transport sends, so a query never blocks the loop and no worker thread is
involved per statement. Concurrency comes from holding several connections (a
pool).

## Options on the async URL

`?lazy_begin=1` (or `PGFLOWRS_LAZY_BEGIN=1`) runs a plain `SELECT` outside a
transaction block, so a read-only request costs no `BEGIN`/`ROLLBACK` round trip.
Statements that lock or write (`FOR UPDATE`, advisory locks, `nextval`, DML, ...)
still open the block, as do REPEATABLE READ and SERIALIZABLE sessions. A
user-defined function that writes, called from a plain `SELECT`, cannot be seen:
that is why it is opt-in.
