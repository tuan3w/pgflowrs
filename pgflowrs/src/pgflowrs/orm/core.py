"""``Orm`` and ``Transaction``: the facade, written once over two primitives.

``_Operations`` implements every public method (``get``, ``find``, ``find_json``,
``count``, ``insert``, ``insert_many``, ``update``, ``update_where``, ``delete``)
against ``self._run(query, params)`` and ``self._run_many(query, rows)``, which send
a prepared statement and return the reply:

* :class:`Orm` sends it on a connection of its own pool for the duration of the call
  (the pool is in autocommit: a statement is atomic and committed when it returns,
  and a reader opens no transaction block);
* :class:`Transaction` pins one connection, opened with an explicit transaction block
  (BEGIN rides in the first statement's flight), so its reads see its writes and no
  other connection does until commit.

Plans (prepared statements, decoders, JSON layouts) live in one dictionary per
``Orm`` keyed by call shape; see :mod:`pgflowrs.orm.reader`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from time import perf_counter
from types import TracebackType
from typing import Any

from sqlalchemy import exc as sa_exc

from .. import dbapi
from .. import sqlalchemy_pgflowrs as _dialects  # noqa: F401  registers the dialects
from ..asyncapi import PoolTimeoutError, _pipeline_error, _sql_json, create_pool
from ..fast import FastDB
from ..prepared import PreparedQuery
from ..sqlalchemy_pgflowrs import pool_options
from . import reader, writer
from .errors import OrmError, translate
from .jsonenc import render
from .schema import ModelInfo, model_info

__all__ = ["Orm", "Transaction"]

_MAX_PLANS = 4096
_MAX_FLIGHT = 32  # statements that share one flight at most
_FLIGHT_BUDGET = (
    400e-6  # seconds a flight may take: its statements run one after the other
)
_SERVICE_FIRST = 15e-6  # assumed seconds per statement of a flight until one has run
_SERVICE_FLOOR = (
    1e-6  # the estimate never falls below it (a flight cannot be that cheap)
)
_SERVICE_CEILING = 10.0  # nor does it rise above it (seconds: a flight is never that slow)
_ALONE = object()  # a read's reply that says: run yourself, alone
_MAX_PARAMETERS = 60000  # the protocol allows 65535 bind parameters in a statement
_STATEMENTS = frozenset(
    {PreparedQuery, writer.WriteQuery}
)  # what the facade sends itself


def _check_count(name: str, value: Any) -> None:
    if value is not None and (value.__class__ is not int or value < 0):
        raise ValueError(f"{name} must be a non-negative int, got {value!r}")


def _flight_error(
    query: Any, params: Mapping[str, Any], failure: BaseException
) -> OrmError | PoolTimeoutError:
    """The error a statement raises when the flight (or the flush) that carried it
    failed, built so that it cannot fail itself: a future left unresolved here would
    leave its caller waiting for ever. A pool timeout stays a ``PoolTimeoutError``,
    as it is for a statement that runs alone."""
    try:
        if isinstance(failure, PoolTimeoutError):
            return PoolTimeoutError(*failure.args)
        if isinstance(failure, dbapi.Error):
            wrapped = query._wrap(failure, params)
            exc = translate(wrapped)
            exc.__cause__ = wrapped
            return exc
        if isinstance(failure, asyncio.CancelledError):
            message = "the statement's flight was cancelled (the Orm is closing)"
        else:
            message = (
                "the statement's flight failed "
                f"({failure.__class__.__name__}: {failure})"
            )
    except Exception as error:  # noqa: BLE001
        failure = error
        message = (
            "the statement's flight failed and its error could not be built "
            f"({error.__class__.__name__}: {error})"
        )
    exc = OrmError(message)
    exc.__cause__ = failure
    return exc


class _Operations:
    """The public methods; subclasses provide the plan cache, the FastDB the
    statements are prepared for and the two sending primitives."""

    __slots__ = ()

    _db: FastDB
    _plans: dict[Any, Any]

    async def _run(
        self, query: Any, params: Mapping[str, Any], spec: bytes | None = None
    ) -> Any:
        raise NotImplementedError

    async def _run_many(self, query: Any, rows: Sequence[Mapping[str, Any]]) -> Any:
        raise NotImplementedError

    async def _send(self, query: Any, params: Mapping[str, Any]) -> Any:
        """``_run`` for a one-statement operation: an ``Orm`` may share a round trip
        between the operations of concurrent callers."""
        raise NotImplementedError

    def _atomic(self) -> Any:
        """An async context manager that makes the statements run inside it one
        transaction and yields the operations to run them on."""
        raise NotImplementedError

    def _plan(self, key: tuple[Any, ...], build: Any, *args: Any) -> Any:
        plan = self._plans.get(key)
        if plan is None:
            if len(self._plans) >= _MAX_PLANS:
                self._plans.clear()
            plan = self._plans[key] = build(self._db, *args)
        return plan

    # -- reads ----------------------------------------------------------------

    def _find_plan(
        self,
        info: ModelInfo,
        where: Mapping[str, Any] | None,
        order_by: Sequence[str] | None,
        limit: int | None,
        offset: int | None,
        columns: Sequence[str] | None,
        load: Mapping[str, Any] | None,
    ) -> tuple[reader.FindPlan, dict[str, Any]]:
        _check_count("limit", limit)
        _check_count("offset", offset)
        shape, params = reader.split_where(where)
        if order_by is not None:
            order_by = (order_by,) if isinstance(order_by, str) else tuple(order_by)
        if columns is not None:
            if isinstance(columns, str):
                raise ValueError("columns must be a list of column names")
            columns = tuple(columns)
            load = None
        frozen = reader.freeze_load(load)
        key = (
            "find",
            info.model,
            shape,
            order_by,
            limit is not None,
            offset is not None,
            columns,
            frozen,
        )
        plan = self._plans.get(key)
        if plan is None:
            if len(self._plans) >= _MAX_PLANS:
                self._plans.clear()
            plan = self._plans[key] = reader.build_find(
                self._db,
                info,
                shape,
                order_by,
                limit is not None,
                offset is not None,
                columns,
                frozen,
            )
        if limit is not None:
            params[reader.LIMIT] = limit
        if offset is not None:
            params[reader.OFFSET] = offset
        return plan, params

    async def get(
        self,
        model: type,
        pk: Any,
        *,
        columns: Sequence[str] | None = None,
        load: Mapping[str, Any] | None = None,
    ) -> Any:
        """The record with primary key ``pk`` (a scalar, or a tuple for a composite
        key), or ``None``. ``columns`` and ``load`` are optional, as for ``find``."""
        info = model_info(model)
        bind = info.pk_bind
        if bind is not None and pk.__class__ is not tuple:
            params = {bind: reader.wide(pk)}
        else:
            params = _pk_params(info, pk)
        if columns is not None or load:
            where = {name: params[f"w__{name}"] for name in info.pk}
            plan, params = self._find_plan(info, where, None, None, None, columns, load)
        else:
            key = ("get", model)
            plan = self._plans.get(key) or self._plan(key, _build_get, info)
        found = plan.decode(await self._send(plan.query, params))
        return found[0] if found else None

    async def find(
        self,
        model: type,
        where: Mapping[str, Any] | None = None,
        order_by: Sequence[str] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        columns: Sequence[str] | None = None,
        load: Mapping[str, Any] | None = None,
    ) -> list[Any]:
        """The records matching ``where``, ordered by ``order_by`` and then by the
        primary key. With ``columns`` the records have only those fields and
        ``load`` is ignored; ``load`` attaches the named relationships."""
        plan, params = self._find_plan(
            model_info(model), where, order_by, limit, offset, columns, load
        )
        return plan.decode(await self._send(plan.query, params))  # type: ignore[no-any-return]

    async def find_json(
        self,
        model: type,
        where: Mapping[str, Any] | None = None,
        order_by: Sequence[str] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        load: Mapping[str, Any] | None = None,
    ) -> bytes:
        """The rows ``find`` returns as a UTF-8 JSON array of objects. The engine
        renders the bytes from the wire cells (see :mod:`pgflowrs.orm.reader`); the
        first call of a shape reads the records once to learn the result columns and
        then runs the statement again for the engine's rendering. A result the engine
        cannot render exactly (an interval, an infinite date...) is rendered from
        records."""
        plan, params = self._find_plan(
            model_info(model), where, order_by, limit, offset, None, load
        )
        spec = plan.spec
        if spec:
            rendered = await self._run(plan.query, params, spec)
            if rendered.__class__ is bytes:
                return rendered  # type: ignore[no-any-return]
            plan.spec = b""
        records = plan.decode(await self._send(plan.query, params))
        if spec is None:
            # The result columns are known now. The records' JSON is what the driver
            # decoded (JSON numbers past 64 bits, 1e1000), so the engine renders this
            # call as well: a shape's first answer equals its later ones.
            plan.spec = spec = reader.json_spec(plan)
            if spec:
                rendered = await self._run(plan.query, params, spec)
                if rendered.__class__ is bytes:
                    return rendered  # type: ignore[no-any-return]
                plan.spec = b""
        return render(plan.json, records)  # type: ignore[arg-type]

    async def count(self, model: type, where: Mapping[str, Any] | None = None) -> int:
        """The number of rows matching ``where``."""
        info = model_info(model)
        shape, params = reader.split_where(where)
        plan = self._plan(("count", model, shape), reader.build_count, info, shape)
        envelope = await self._send(plan.query, params)
        return int(envelope["rows"][0][0])

    # -- writes ---------------------------------------------------------------

    async def insert(self, model: type, values: Mapping[str, Any]) -> Any:
        """Insert one row and return it as read back (``RETURNING``): server defaults
        applied."""
        info = model_info(model)
        names = tuple(values)
        query = self._plan(("insert", model, names), writer.build_insert, info, names)
        return query._decode_records(await self._send(query, values))[0]

    async def insert_many(self, model: type, rows: Sequence[Mapping[str, Any]]) -> int:
        """Insert ``rows`` in one statement (one transaction when their shapes
        differ); rows may omit columns that have server defaults. The row count."""
        rows = rows if isinstance(rows, list) else list(rows)
        if not rows:
            return 0
        info = model_info(model)
        names = tuple(rows[0])
        if (
            names
            and len(rows) <= max(1, _MAX_PARAMETERS // len(names))
            and set(map(len, rows)) == {len(names)}
        ):
            # the generated encoder reads every row by the first row's names, so
            # rows of the same width that differ in a name are found there
            query = self._plan(
                ("insert_many", model, names), writer.build_insert_many, info, names
            )
            if query._fast_columns is not None:
                try:
                    return await self._insert_chunk(query, rows)
                except writer.ShapeMismatch:
                    pass
        shapes = {tuple(row) for row in rows}
        if len(shapes) == 1:
            (names,) = shapes
            if names:
                return await self._insert_rows(info, names, rows)
        groups: dict[frozenset[str], list[Mapping[str, Any]]] = {}
        for row in rows:
            groups.setdefault(frozenset(row), []).append(row)
        for members in groups.values():
            names = tuple(members[0])
            if names:  # an unknown column is refused before any group is sent
                self._plan(
                    ("insert_many", model, names), writer.build_insert_many, info, names
                )
        async with self._atomic() as ops:
            total = 0
            for members in groups.values():
                total += await ops._insert_rows(info, tuple(members[0]), members)
        return total

    async def _insert_rows(
        self, info: ModelInfo, names: tuple[str, ...], rows: list[Mapping[str, Any]]
    ) -> int:
        if not names:  # DEFAULT VALUES cannot be batched
            for row in rows:
                await self.insert(info.model, row)
            return len(rows)
        query = self._plan(
            ("insert_many", info.model, names), writer.build_insert_many, info, names
        )
        size = max(1, _MAX_PARAMETERS // len(names))
        if len(rows) <= size:
            return await self._insert_chunk(query, rows)
        async with self._atomic() as ops:
            total = 0
            for start in range(0, len(rows), size):
                total += await ops._insert_chunk(query, rows[start : start + size])
        return total

    async def _insert_chunk(self, query: Any, rows: Sequence[Mapping[str, Any]]) -> int:
        envelope = await self._run_many(query, rows)
        return int(envelope.get("rows_affected", len(rows)))

    async def update(self, model: type, pk: Any, changes: Mapping[str, Any]) -> Any:
        """Set ``changes`` on the row with primary key ``pk`` and return it as read
        back, or ``None`` when there is no such row (no changes: the row itself)."""
        if not changes:
            return await self.get(model, pk)
        info = model_info(model)
        names = tuple(changes)
        query = self._plan(("update", model, names), writer.build_update, info, names)
        params = _pk_params(info, pk)
        for name, value in changes.items():
            params[f"s__{name}"] = value
        found = query._decode_records(await self._send(query, params))
        return found[0] if found else None

    async def update_where(
        self, model: type, where: Mapping[str, Any] | None, changes: Mapping[str, Any]
    ) -> int:
        """Set ``changes`` on every row matching ``where``; the affected row count (no
        changes: the number of matching rows)."""
        if not changes:
            return await self.count(model, where)
        info = model_info(model)
        shape, params = reader.split_where(where)
        names = tuple(changes)
        query = self._plan(
            ("update_where", model, shape, names),
            writer.build_update_where,
            info,
            shape,
            names,
        )
        for name, value in changes.items():
            params[f"s__{name}"] = value
        envelope = await self._send(query, params)
        return int(envelope.get("rows_affected", 0))

    async def delete(self, model: type, pk: Any) -> bool:
        """Delete the row with primary key ``pk``; whether there was one."""
        info = model_info(model)
        query = self._plan(("delete", model), writer.build_delete, info)
        envelope = await self._send(query, _pk_params(info, pk))
        return int(envelope.get("rows_affected", 0)) > 0


def _build_get(db: FastDB, info: ModelInfo) -> reader.FindPlan:
    shape = tuple((name, "eq", None) for name in info.pk)
    plan = reader.build_find(db, info, shape, None, False, False, None, ())
    plan.query._single_row()
    return plan


def _pk_params(info: ModelInfo, pk: Any) -> dict[str, Any]:
    names = info.pk
    if len(names) == 1:
        if pk.__class__ is tuple:
            if len(pk) != 1:
                raise ValueError(
                    f"{info.name} has a single-column primary key, got {pk!r}"
                )
            pk = pk[0]
        return {f"w__{names[0]}": reader.wide(pk)}
    if pk.__class__ not in (tuple, list) or len(pk) != len(names):
        raise ValueError(
            f"{info.name} has the composite primary key {names}, got {pk!r}"
        )
    return {f"w__{name}": reader.wide(value) for name, value in zip(names, pk)}


class Orm(_Operations):
    """The facade over a pgflowrs SQLAlchemy engine; see :mod:`pgflowrs.orm`."""

    __slots__ = (
        "_active",
        "_db",
        "_flights",
        "_plans",
        "_pool",
        "_queue",
        "_scheduled",
        "_service",
    )

    def __init__(self, engine: Any) -> None:
        sync_engine = getattr(engine, "sync_engine", engine)
        dialect = sync_engine.dialect
        if not hasattr(dialect, "create_connect_args") or "pgflowrs" not in str(
            sync_engine.url.drivername
        ):
            raise sa_exc.ArgumentError(
                "Orm needs an engine on the pgflowrs driver "
                f"(got {sync_engine.url.drivername!r})"
            )
        # The Orm opens its own connections and never applies an engine's isolation_level:
        # honouring it silently would be a lie, so it is refused (the level to use belongs
        # in the database's default_transaction_isolation, which a lazy transaction reads).
        level = (
            getattr(dialect, "isolation_level", None)
            or getattr(dialect, "_on_connect_isolation_level", None)
            or sync_engine.get_execution_options().get("isolation_level")
        )
        if level:
            raise sa_exc.ArgumentError(
                f"Orm does not apply the engine's isolation_level ({level!r}): set "
                "default_transaction_isolation on the database or role instead"
            )
        options = pool_options(sync_engine)
        options.pop("lazy_begin", None)
        size = int(getattr(sync_engine.pool, "size", lambda: 10)())
        pool = create_pool(max_size=max(size, 1), autocommit=True, **options)
        self._db = FastDB(pool, dialect, engine=sync_engine)
        self._pool = pool
        self._plans = {}
        self._active = 0  # statements and flights on the wire
        self._queue: list[tuple[Any, Mapping[str, Any], bytes, bytes | None, Any]] = []
        self._scheduled = False
        self._service = _SERVICE_FIRST
        self._flights: set[asyncio.Task[None]] = set()

    async def _run(
        self, query: Any, params: Mapping[str, Any], spec: bytes | None = None
    ) -> Any:
        """One statement on a connection of the pool for the duration of the call (with
        ``spec``, a ``find_json``: the engine renders the rows, see ``reader``)."""
        self._active += 1
        try:
            if query.__class__ not in _STATEMENTS:
                return await query._run(params, spec)
            sql, payload = query._encode(params)
            pool = self._pool
            conn = pool._take()
            if conn is None:
                conn = await pool._acquire_conn()
            state = conn._state
            broken = False
            try:
                if spec is None:
                    return await state.exec_query(
                        sql, payload, False, False, query._sig, query._native
                    )
                return await state.exec_query_json(sql, payload, False, spec)
            except dbapi.Error as error:
                broken = query._dialect.is_disconnect(error, None, None)
                raise query._wrap(error, params) from error
            finally:
                if broken or state.in_transaction:
                    await pool.give_back(conn, broken)
                else:
                    pool.release(conn)
        except (sa_exc.SQLAlchemyError, dbapi.Error) as error:
            raise translate(error) from error
        finally:
            self._active -= 1

    def _send(self, query: Any, params: Mapping[str, Any]) -> Any:
        """Alone on the wire a statement runs at once; while other statements are on
        the wire the statements of one event-loop turn leave together in ONE flight
        (one write, one read, one wake-up for all of them). Each has its own Sync,
        so it is its own implicit transaction: it fails or commits alone. Returns
        the awaitable (no coroutine of its own for the statement that runs alone).
        Writes never share: each commits (a WAL flush) and the server flushes the
        commits of different connections together but those of one flight one by one."""
        if query.__class__ is not PreparedQuery or not (self._active or self._queue):
            return self._run(query, params)
        return self._share(query, params)

    async def _share(self, query: Any, params: Mapping[str, Any]) -> Any:
        try:
            sql, payload = query._encode(params)
        except sa_exc.SQLAlchemyError as error:
            raise translate(error) from error
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        if not self._scheduled:
            loop.call_soon(self._flush)
            self._scheduled = True
        self._queue.append((query, params, sql, payload, future))
        reply = await future
        if reply is _ALONE:
            return await self._run(query, params)
        return reply

    def _flush(self) -> None:
        """The loop's callback that sends the statements queued during its turn. Nobody
        awaits what it raises: whatever goes wrong here fails the statements it
        holds (an exception that escaped would leave them waiting for ever)."""
        self._scheduled = False
        queue = self._queue
        batch = [item for item in queue if not item[4].done()]
        queue.clear()
        if not batch:
            return
        try:
            self._dispatch(batch)
        except BaseException as error:
            self._service = _SERVICE_FIRST  # no estimate that led here is to be trusted
            for query, params, _, _, future in batch:
                if not future.done():
                    future.set_exception(_flight_error(query, params, error))
            if not isinstance(error, Exception):
                raise

    def _dispatch(
        self, batch: list[tuple[Any, Mapping[str, Any], bytes, bytes | None, Any]]
    ) -> None:
        # Statements of a flight run one after the other on the server, those of
        # different flights in parallel: share a connection only as long as that
        # costs no more than ``_FLIGHT_BUDGET``, by the time a statement of the
        # recent flights took. Too heavy to share: everyone runs alone (and the
        # estimate decays, so that a lighter workload is noticed).
        service = self._service
        if not _SERVICE_FLOOR <= service < _SERVICE_CEILING:  # also false for NaN
            service = self._service = _SERVICE_FIRST
        limit = min(int(_FLIGHT_BUDGET / service), _MAX_FLIGHT)
        if limit < 2 or len(batch) == 1:
            self._service = max(service * 0.9, _SERVICE_FLOOR)
            for item in batch:
                item[4].set_result(_ALONE)
            return
        flights = -(-len(batch) // limit)
        size = -(-len(batch) // flights)
        loop = asyncio.get_running_loop()
        for start in range(0, len(batch), size):
            part = batch[start : start + size]
            if len(part) == 1:
                part[0][4].set_result(_ALONE)
                continue
            flight = loop.create_task(self._flight(part))
            self._flights.add(flight)
            flight.add_done_callback(self._flights.discard)

    async def _flight(
        self, batch: list[tuple[Any, Mapping[str, Any], bytes, bytes | None, Any]]
    ) -> None:
        """One connection, one write, one read for the statements of ``batch``. A
        statement the engine did not send (``aborted``: another one of the flight
        could not be bound) runs again alone; one that was sent is never repeated:
        its reply, or the failure of the flight, goes to its caller."""
        self._active += 1
        pool = self._pool
        failure: BaseException | None = None
        try:
            conn = await pool._acquire_conn()
            broken = False
            started = perf_counter()
            try:
                envelope = await conn._state.execute_independent_payload(
                    b"["
                    + b",".join(
                        [
                            b"[%b,%b,%d]"
                            % (_sql_json(sql), body or b"null", query._sig)
                            for query, _, sql, body, _ in batch
                        ]
                    )
                    + b"]"
                )
            except dbapi.Error as error:
                broken = batch[0][0]._dialect.is_disconnect(error, None, None)
                raise
            finally:
                if broken:
                    await pool.discard(conn)
                else:
                    pool.release(conn)
            elapsed = conn._state.replied - started
            if elapsed > 0:  # none when the engine answered without a round trip
                self._service = max(
                    min(elapsed / len(batch), self._service * 1.5), _SERVICE_FLOOR
                )
            for (query, params, _, _, future), entry in zip(
                batch, envelope["results"], strict=True
            ):
                if future.done():
                    continue
                error = entry.get("error")
                if error is None:
                    future.set_result(entry)
                elif error.get("aborted"):
                    future.set_result(_ALONE)
                else:
                    wrapped = query._wrap(_pipeline_error(error), params)
                    exc = translate(wrapped)
                    exc.__cause__ = wrapped
                    future.set_exception(exc)
        except BaseException as error:
            failure = error
            if not isinstance(error, Exception):
                raise
        finally:
            self._active -= 1
            for query, params, _, _, future in batch:
                if future.done():
                    continue
                if failure is None:
                    future.set_result(_ALONE)
                else:
                    future.set_exception(_flight_error(query, params, failure))

    async def _run_many(self, query: Any, rows: Sequence[Mapping[str, Any]]) -> Any:
        try:
            return await query._run_many(rows)
        except (sa_exc.SQLAlchemyError, dbapi.Error) as error:
            raise translate(error) from error

    def _atomic(self) -> Transaction:
        return Transaction(self)

    def transaction(self) -> Transaction:
        """``async with orm.transaction() as tx:`` runs ``tx.get`` / ``find`` /
        ``insert`` ... on one connection: committed on exit, rolled back on an
        exception."""
        return Transaction(self)

    async def close(self) -> None:
        """Close the connections."""
        flights = list(self._flights)
        for flight in flights:
            flight.cancel()
        if flights:
            await asyncio.gather(*flights, return_exceptions=True)
        await self._db.close()

    async def __aenter__(self) -> Orm:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class _Same:
    """``_atomic`` of a transaction: it already is one."""

    __slots__ = ("_tx",)

    def __init__(self, tx: Transaction) -> None:
        self._tx = tx

    async def __aenter__(self) -> Transaction:
        return self._tx

    async def __aexit__(self, *exc: object) -> None:
        return None


class Transaction(_Operations):
    """One connection with an open transaction; see :meth:`Orm.transaction`.

    The statements of a transaction run one at a time (a lock serialises callers
    that share it). After a database error the transaction is aborted as in
    PostgreSQL: every later statement fails until the block ends, which rolls back.
    Leaving the block (normally, by an exception or by cancellation) always returns
    the connection: committed or rolled back and reusable, or, when that could not
    be established, dropped.
    """

    __slots__ = ("_conn", "_db", "_lazy", "_lock", "_orm", "_plans", "_wrote")

    def __init__(self, orm: Orm) -> None:
        self._orm = orm
        self._db = orm._db
        self._plans = orm._plans
        self._conn: Any = None
        self._lock = asyncio.Lock()
        self._wrote = False  # a statement that may change data has been sent
        self._lazy = False  # the connection's lazy_begin before the block

    async def __aenter__(self) -> Transaction:
        if self._conn is not None:
            raise OrmError("the transaction is already open")
        pool = self._db._pool
        conn = pool._take()
        if conn is None:
            try:
                conn = await pool._acquire_conn()
            except dbapi.Error as error:
                raise translate(error) from error
        state = conn._state
        try:
            conn.autocommit = False
        except BaseException:
            pool.release(conn)
            raise
        # The block opens with the first statement that is not a plain SELECT, in
        # the same flight (a plain SELECT of the facade sees the same data inside
        # the block or outside it, under READ COMMITTED; a block that only read
        # sends no BEGIN and no COMMIT)
        self._lazy = state.lazy_begin
        state.lazy_begin = True
        self._conn = conn
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        conn, self._conn = self._conn, None
        if conn is None:
            return
        pool = self._db._pool
        state = conn._state
        state.lazy_begin = self._lazy
        healthy = False
        try:
            if not state.in_transaction:
                pass  # no statement was sent: nothing to end
            elif (
                (exc_type is not None or not self._wrote)
                and not state.isolated
                and state.exec_nowait(
                    b"ROLLBACK" if exc_type is not None else b"COMMIT"
                )
            ):
                # Nobody needs the reply: a ROLLBACK cannot fail in a way that matters
                # and the COMMIT of a transaction that only read has nothing to check
                # (no constraint to defer, no write to conflict). The connection's next
                # statement waits for it.
                state.in_transaction = False
            elif exc_type is None:
                await conn.commit()
            else:
                await conn.rollback()
            healthy = True
        except dbapi.Error as error:
            healthy = isinstance(error, dbapi.IntegrityError)
            if exc_type is None:
                raise translate(error) from error
        except Exception as error:
            # not the driver's: what the server did with the block is not known, and
            # the connection is dropped (the server rolls back what is not committed)
            if exc_type is None:
                raise OrmError(
                    "the transaction could not be ended and its connection was "
                    f"dropped ({error.__class__.__name__}: {error})"
                ) from error
        finally:
            try:
                if healthy:
                    conn.autocommit = True
                else:
                    state.terminate()
            except Exception:  # noqa: BLE001
                state.terminate()
            pool.release(conn)

    def transaction(self) -> Any:
        raise OrmError("nested transactions are not supported")

    def _atomic(self) -> _Same:
        return _Same(self)

    def _connection(self) -> Any:
        conn = self._conn
        if conn is None:
            raise OrmError("the transaction is not open")
        return conn

    async def _run(
        self, query: Any, params: Mapping[str, Any], spec: bytes | None = None
    ) -> Any:
        conn = self._conn
        if conn is None:
            raise OrmError("the transaction is not open")
        lock = self._lock
        if lock._locked or lock._waiters:  # type: ignore[attr-defined]
            await lock.acquire()
        else:
            lock._locked = True  # type: ignore[attr-defined]  # what acquire does when free
        try:
            state = conn._state
            if not state.isolation_known:
                # the lazy block is sound under READ COMMITTED only: ask the session once,
                # in the statement's own wait for an idle connection (cancellable there)
                try:
                    await state.learn_isolation()
                except dbapi.Error as error:
                    raise translate(error) from error
            if state.lazy_begin and state.in_transaction:
                state.lazy_begin = False  # the block is open: no statement to classify
            if query.__class__ is writer.WriteQuery:
                self._wrote = True
            if (
                query.__class__ not in _STATEMENTS
                or state.readonly is not None
                or state.deferrable is not None
            ):
                return await query._run_on(conn, params, spec)
            sql, payload = query._encode(params)
            if (
                state.rendering is not None
                or state.inflight
                or state._delivered is not None
            ):
                await state.idle()
            try:
                if spec is None:
                    return await state.exec_query(
                        sql,
                        payload,
                        state.begin_needed(query._sql_text),
                        False,
                        query._sig,
                        query._native,
                    )
                return await state.exec_query_json(
                    sql, payload, state.begin_needed(query._sql_text), spec
                )
            except dbapi.Error as error:
                raise query._wrap(error, params) from error
        except sa_exc.SQLAlchemyError as error:
            raise translate(error) from error
        finally:
            lock.release()

    async def _run_many(self, query: Any, rows: Sequence[Mapping[str, Any]]) -> Any:
        conn = self._connection()
        self._wrote = True
        async with self._lock:
            try:
                return await query._run_many_on(conn, rows)
            except sa_exc.SQLAlchemyError as error:
                raise translate(error) from error

    _send = _run
