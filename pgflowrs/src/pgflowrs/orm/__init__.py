"""pgflowrs.orm: a stateless, shape-planned ORM facade over the pgflowrs driver.

Models are ordinary SQLAlchemy declarative classes (the schema, the column types and
the relationships are read from ``Model.__table__`` / ``Model.__mapper__``); there is
no session, no identity map, no unit of work and no lazy loading. Every call is one
explicit statement, or one pipelined flight of statements when relationships are
loaded::

    from sqlalchemy.ext.asyncio import create_async_engine
    from pgflowrs.orm import IntegrityError, Orm

    engine = create_async_engine("postgresql+pgflowrs_async://user:pw@host/db")
    orm = Orm(engine)                                    # inside the running loop

    user = await orm.get(User, 42)                       # a record, or None
    users = await orm.find(
        User,
        where={"active": True, "age": ("ge", 18), "role": ("in", ["a", "b"])},
        order_by=["-created", "name"], limit=20, offset=40,
        load={"orders": {"items": {}}, "profile": {}},   # one flight, whatever the depth
    )
    page = await orm.find(User, columns=["id", "name"])  # projection: only those fields
    body = await orm.find_json(User, limit=50)           # bytes: the same rows as JSON
    n = await orm.count(User, {"active": True})

    created = await orm.insert(User, {"name": "ann"})    # RETURNING *: server defaults applied
    await orm.insert_many(User, [{"name": "a"}, {"name": "b"}])      # -> 2
    await orm.update(User, 42, {"name": "bob"})          # the row, or None when absent
    await orm.update_where(User, {"active": False}, {"role": "x"})   # -> affected rows
    await orm.delete(User, 42)                           # -> bool

    async with orm.transaction() as tx:                  # the same methods on one connection
        order = await tx.insert(Order, {"user_id": 42})
        assert await tx.get(Order, order.id) is not None  # reads see the transaction's writes

    await orm.close()

Models
------

Any mapped declarative class. The attribute name of every column must equal its column
name (a mapping that renames one is refused with ``OrmError``: records and ``where`` are
keyed by column name). Columns, in table order, are the fields of a record and the keys
of a JSON object. Composite primary keys work everywhere a key is taken (``get`` takes
a tuple, ``update`` / ``delete`` too). Python-side column defaults (``default=``,
``onupdate=``) are NOT applied: an omitted column takes its *server* default
(``server_default``, serial / identity, ``now()``...).

Reading
-------

``get(Model, pk, *, columns=None, load=None)``
    The record with that primary key or ``None``. A scalar for a one-column key, a tuple
    (or list) of the right length for a composite one, else ``ValueError``.

``find(Model, where=None, order_by=None, limit=None, offset=None, columns=None, load=None)``
    ``where`` is a dict ANDed together: ``{column: value}`` is equality (``None`` is
    ``IS NULL``), ``{column: (op, value)}`` takes ``op`` in ``"in"``, ``"ne"``, ``"gt"``,
    ``"ge"``, ``"lt"``, ``"le"``, ``"isnull"`` (``("isnull", True)`` is ``IS NULL``,
    ``("ne", None)`` is ``IS NOT NULL``, ``("in", [])`` matches nothing, ``("ne", v)``
    excludes NULLs as SQL ``<>`` does). A *tuple* is always an ``(op, value)`` pair, a list
    is a plain value (array equality). ``order_by`` is ``"col"`` / ``"-col"`` items (or one
    string); the primary key is appended when the keys do not cover it, so results and
    pages are deterministic even without ``order_by``. ``limit`` / ``offset`` are
    non-negative ints. ``columns`` is a projection: the records have only those fields and
    nothing is loaded. ``load`` is a nested dict of relationship names
    (``{"children": {"toys": {}}, "owner": {}}``; one-to-many, many-to-one, one-to-one and
    many-to-many); related rows are attached under the relationship's name, a list for a
    to-many relationship and a record or ``None`` for a to-one one, ordered by the
    relationship's ``order_by`` and then by the target's primary key. The whole graph is
    one pipelined flight of ``1 + relationships`` statements on one connection (see
    ``pgflowrs.graph``). Unknown columns, relationships or operators raise ``ValueError``
    before anything is sent.

``find_json(Model, where=None, order_by=None, limit=None, offset=None, load=None)``
    The same rows as UTF-8 JSON ``bytes`` (an array of objects: the columns in table order,
    then the loaded relationships). The engine renders the bytes straight from the wire
    cells: no Python object is made for a cell (the first call of a shape also reads the
    records, once, to learn the result columns, so it runs the statement twice).
    The JSON form of a value is that of the Python value ``find`` returns: ints, floats
    (``NaN`` / ``Infinity`` as Python's ``json`` writes them), bools and ``null`` native,
    text as a string, ``Decimal`` as ``str(Decimal)`` (``"10.05"``, and ``"1E-7"`` below
    ``1e-6`` as Python writes it), UUID lowercase and hyphenated, ``datetime`` / ``date`` /
    ``time`` as ``isoformat()`` (``+00:00`` for ``timestamptz``, microseconds only when
    not zero), an ``Enum`` as its database label, JSON / JSONB as the document, passed
    through exactly as the database holds it (integers past 64 bits, ``1e1000``), and
    arrays as nested arrays (any dimension). A result the engine cannot render exactly
    (an ``interval``, ``bytea``, range, ``timetz``, infinite or out-of-range dates,
    ``time`` ``24:00``, a type without a binary form) is rendered from records in Python
    instead, transparently, for that call and every later call of that shape. ``interval``
    is ``str(timedelta)`` there; ``inet`` / ``cidr`` and range columns have no JSON form
    and raise ``TypeError`` (read them with ``find``).

``count(Model, where=None)``
    The number of matching rows.

A record is a namedtuple, one class per result shape (named after the model): fields by
position and by attribute, ``rec._asdict()`` (loaded relationships nested as dicts, lists
of dicts for to-many), the values exactly what SQLAlchemy's column types return
(``Decimal``, ``UUID``, aware ``datetime``, the ``Enum`` member, parsed JSONB, lists for
arrays, ``None`` for NULL). A column whose name is not an identifier is readable by position
only. Records hold no connection and no reference to the ``Orm`` and stay valid for as long
as anyone keeps them.

Writing
-------

``insert(Model, values)``
    ``INSERT ... RETURNING`` every column: the record as stored, server defaults applied;
    ``{}`` is ``DEFAULT VALUES``.

``insert_many(Model, rows)``
    Rows with one key set go in ONE multi-row statement (chunked below the protocol's
    65535 bind parameters; one transaction when more than one chunk); rows with different
    key sets are grouped by key set and run in one transaction. Returns the row count; an
    empty list returns 0 without a statement.

``update(Model, pk, changes)``
    ``UPDATE ... RETURNING`` the record, or ``None`` when there is no such row; no
    ``changes`` returns ``get``.

``update_where(Model, where, changes)``
    The number of rows updated (no ``changes``: the number of matching rows; no ``where``:
    every row).

``delete(Model, pk)``
    Whether a row was deleted.

Unknown columns in ``values`` / ``changes`` / ``where`` raise ``ValueError`` before anything
is sent. Values are the Python values SQLAlchemy's column types accept (``Enum`` member,
``UUID``, ``Decimal``, datetimes, dict / list for JSON, list for ARRAY). A failing
``insert_many`` or ``update_where`` leaves no partial effect.

Transactions
------------

``async with orm.transaction() as tx:`` pins one connection of the pool; ``tx`` has the
methods above (``find_json`` too) and they run on that connection, one at a time (a lock
serialises tasks that share ``tx``). ``BEGIN`` rides in the first statement, so an empty
block sends nothing; the block commits on a clean exit and rolls back on any exception
(``BaseException`` and cancellation included, the exception propagates unchanged).
Reads see the transaction's own writes and other connections see them after the commit
(READ COMMITTED). The block opens lazily, at the first statement that is not a plain SELECT, in
that statement's flight: a block that only reads sends no ``BEGIN`` / ``COMMIT``, and a read that
fails before the first write does NOT abort the block (none is open yet; PostgreSQL would abort
it). Once a write has opened it, a database error leaves the transaction aborted as in
PostgreSQL: every later statement raises ``OrmError`` until the block ends, and a normal exit then
rolls back. This is sound under READ COMMITTED, where every statement has its own snapshot; a
connection whose default isolation is REPEATABLE READ or SERIALIZABLE (read once, with one
``SHOW``) keeps the eager block, and ``Orm`` refuses an engine ``isolation_level`` it would not
apply (set ``default_transaction_isolation`` on the database or role instead).
A connection whose commit or rollback could not be completed is dropped, never
handed out again. Transactions do not nest (``tx.transaction()`` raises ``OrmError``) and a
``tx`` is unusable after its block. A transaction holds one connection: waiting for an
``orm.<method>`` from inside one, on a pool that has no connection left, can deadlock.

Errors
------

Everything the layers below raise is translated where a statement is sent, so callers see
only ``ValueError`` (a call that names an unknown column / relationship / operator, a bad
key, limit or ``columns``), :class:`IntegrityError` (SQLSTATE class 23: unique, foreign
key, not null, check, exclusion) and :class:`OrmError` (every other database error, a
refused model, a misuse of a transaction). ``IntegrityError`` is an ``OrmError``; both
chain the driver's error as ``__cause__``. After any of them the ``Orm`` is fully usable.

Semantics
---------

* Nothing is cached between calls: every read sees what is committed when it is sent.
  Only things derived from the model and the call's *shape* are cached (SQL text, binders,
  decoders, record classes), per ``Orm``.
* Outside ``transaction()`` each call is atomic and committed when it returns (the pool is
  in autocommit: no ``BEGIN`` / ``COMMIT`` round trips).
* ``asyncio.gather`` on one ``Orm`` is safe. Concurrent reads of one event-loop turn may
  leave together in one flight on one connection (one write, one read, one wake-up); each
  statement has its own ``Sync``, so it commits, fails and is cancelled alone. Writes never
  share a flight.
* Cancelling a call at any moment leaves the ``Orm`` usable: the connection drains the
  abandoned statement before it is handed out again, a later call never receives its
  reply, and no connection is left in an open transaction. A cancelled write is
  all-or-nothing.
* A graph read (``load``) is several statements of one implicit transaction under READ
  COMMITTED, not one snapshot: a row committed in between can show a parent without a
  child that appeared a moment later; use ``REPEATABLE READ`` at the database
  (``default_transaction_isolation``) where that matters.
* An ``Orm`` uses at most the engine's pool size in connections (10 when the engine has no
  pool), opens them lazily, is bound to the event loop it is first used on and is closed
  with ``await orm.close()`` (also ``async with Orm(engine) as orm``); a call on a closed
  ``Orm``, or one waiting for a connection when it is closed, raises ``OrmError``. Works on
  asyncio and uvloop.
* The model is read once per class and process. Statements are prepared on the server per
  connection and cached for its life: DDL run through this process re-prepares them, but a
  migration run by *another* process that changes the type of a selected column (or drops and
  re-adds it) makes the cached statements fail with ``OrmError`` ("cached plan must not
  change result type") until the ``Orm`` is recreated; it never returns wrong data. A table
  dropped and recreated, reordered columns and ``ADD COLUMN`` are picked up.

What differs from SQLAlchemy
----------------------------

* No ``Session``: no identity map (two reads of a row are two equal records), no unit of
  work (a write is one explicit statement, never a flush), no change tracking, no
  expiry, no lazy loading (ask for ``load`` up front), no events or loader options, no
  Python-side defaults, no ``Mapper`` polymorphism (a polymorphic target loads its base
  columns only).
* Records are namedtuples, not instances: they are immutable and know nothing about the
  database; write through ``update`` / ``insert``.
* No expression language in ``where``: a dict of columns with the operators above, ANDed.
  Joins, ``OR``, ``LIKE``, aggregates, locks, CTEs and raw SQL are out of scope; use
  SQLAlchemy Core with ``pgflowrs.prepared.prepare`` / ``pgflowrs.fast.FastDB`` (same
  engine, same types) or a normal ``AsyncSession`` for them.
* ``find`` / ``find_json`` order by the primary key when no ``order_by`` covers it.
* A relationship ``load`` is one pipelined flight with one statement per relationship
  however many parents (``selectinload`` chunks at 500) and, with ``offset``, the page's
  keys are selected in a subquery.
* ``find_json`` has no SQLAlchemy counterpart: it replaces ``json.dumps`` of hand-built dicts.

How to opt out
--------------

The facade is opt-in: nothing imports ``pgflowrs.orm`` unless you do, and the models stay
ordinary SQLAlchemy models, so a call site moves back to an ``AsyncSession`` (or to
``FastAsyncSession``) one query at a time. ``Orm(engine)`` needs an engine on the pgflowrs
driver and uses its own pool, so it is never in the way of the engine's connections. The
driver changes the facade depends on (the combined engine calls, columns left out of
replies by signature) are transparent to every other surface; set
``PGFLOWRS_NO_COMBINED_CALLS=1`` to run every connection on the separate engine calls.

How it is built
---------------

* ``schema``: a model is read once (columns in table order, primary key, relationships,
  Enum label functions).
* ``reader`` / ``writer``: a call's arguments split into a *shape* (compared columns and
  operators, ordering, projection, ``load`` tree, whether there is a limit / offset) and
  *values*. The shape keys a per-``Orm`` plan cache; a miss builds the SQLAlchemy Core
  statement once, compiles it for the engine's dialect and prepares it
  (``pgflowrs.prepared.PreparedQuery``, or ``pgflowrs.graph.prepare_graph`` for loads); a
  hit binds the values to the prepared statement. SQL text, bind and result processors,
  decoders, write encoders (generated code, ``orjson`` when installed) and record classes
  are per shape, never per call.
* ``core``: ``Orm`` and ``Transaction`` implement the one set of methods over two
  primitives, send a statement on a pooled connection or on the pinned one. A read that
  finds other statements on the wire joins the flight its event-loop turn collects
  (``ffi_conn_submit_independent``: a Bind / Execute / Sync per statement).
* ``jsonenc``: ``find_json`` of a shape the engine cannot render renders the records with
  the standard library's ``json``.
* The engine side is ``engine/src/jsonout.rs`` (rendering and assembly of nested rows from
  the wire cells) and the combined ``ffi_conn_*_io`` entry points.
"""

from .core import Orm, Transaction
from .errors import IntegrityError, OrmError

__all__ = ["IntegrityError", "Orm", "OrmError", "Transaction"]
