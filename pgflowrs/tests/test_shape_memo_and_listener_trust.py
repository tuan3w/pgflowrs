"""The column-signature memo (``asyncapi._note_shape``) and the listener-trust cache (``session._ListenerGroup``).

Both are caches whose wrong answer is silent: a stale shape decodes the wrong columns, a stale verdict ignores a listener that was added.
``_note_shape`` needs no server; the cursor test and the listener tests use an engine that never connects or one live statement.
"""

from __future__ import annotations

import uuid

import pytest
import qa_support

from pgflowrs import asyncapi

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import event  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

from pgflowrs import session  # noqa: E402


COLUMNS = [{"name": "a", "type_oid": 23, "type_name": "int4"}]


@pytest.fixture
def shapes(monkeypatch):
    table: dict = {}
    monkeypatch.setattr(asyncapi, "_SHAPES", table)
    return table


def test_a_reply_that_names_its_columns_is_remembered(shapes) -> None:
    asyncapi._note_shape(b"SELECT 1", None, {"columns": COLUMNS, "sig": 7}, True)
    shape = shapes[b"SELECT 1"]
    assert shape.sig == 7 and shape.columns == COLUMNS and shape.suffix == b",7]"


def test_the_same_signature_keeps_the_shape_and_a_new_one_replaces_it(shapes) -> None:
    asyncapi._note_shape(b"S", None, {"columns": COLUMNS, "sig": 7}, True)
    first = shapes[b"S"]
    asyncapi._note_shape(b"S", first, {"columns": COLUMNS, "sig": 7}, True)
    assert shapes[b"S"] is first, "a reply with the known signature replaced its shape"
    changed = [{"name": "b", "type_oid": 25, "type_name": "text"}]
    asyncapi._note_shape(b"S", first, {"columns": changed, "sig": 8}, True)
    assert shapes[b"S"] is not first and shapes[b"S"].sig == 8 and shapes[b"S"].columns == changed


def test_a_reply_without_columns_is_not_remembered(shapes) -> None:
    asyncapi._note_shape(b"S", None, {"columns": [], "sig": 7}, True)
    assert shapes == {}


def test_a_reply_that_leaves_its_columns_out_gets_the_shapes_description_once_per_inet_mode(shapes) -> None:
    asyncapi._note_shape(b"S", None, {"columns": COLUMNS, "sig": 7}, True)
    shape = shapes[b"S"]
    one, two, other = {"sig": 7}, {"sig": 7}, {"sig": 7}
    asyncapi._note_shape(b"S", shape, one, True)
    asyncapi._note_shape(b"S", shape, two, True)
    asyncapi._note_shape(b"S", shape, other, False)
    assert one["_info"] is two["_info"] is shape.info[True], "the description of a shape is computed once"
    assert other["_info"] is shape.info[False] and shape.info[False] is not shape.info[True]
    description, plan = one["_info"]
    assert [d[0] for d in description] == ["a"]


def test_a_reply_that_leaves_its_columns_out_for_another_shape_gets_nothing(shapes) -> None:
    asyncapi._note_shape(b"S", None, {"columns": COLUMNS, "sig": 7}, True)
    reply = {"sig": 9}
    asyncapi._note_shape(b"S", shapes[b"S"], reply, True)
    assert "_info" not in reply
    reply = {"sig": 9}
    asyncapi._note_shape(b"S", None, reply, True)  # nothing was asked with: nothing to fill in, and no error
    assert "_info" not in reply


def test_the_table_is_emptied_when_it_is_full(shapes, monkeypatch) -> None:
    monkeypatch.setattr(asyncapi, "_SHAPES_LIMIT", 3)
    for i in range(3):
        asyncapi._note_shape(f"S{i}".encode(), None, {"columns": COLUMNS, "sig": i}, True)
    assert len(shapes) == 3
    asyncapi._note_shape(b"S9", None, {"columns": COLUMNS, "sig": 9}, True)
    assert list(shapes) == [b"S9"]


def test_the_cursor_path_remembers_a_statements_columns_and_follows_its_table(dsn) -> None:
    table = f"shape_{uuid.uuid4().hex[:8]}"

    async def rows(conn, sql):
        cur = conn.cursor()
        await cur.execute(sql)
        out = [list(r) for r in await cur.fetchall()]
        await conn.rollback()
        return out

    async def body() -> None:
        conn = await asyncapi.connect(dsn)
        conn.autocommit = True
        try:
            cur = conn.cursor()
            await cur.execute(f"CREATE TABLE {table} (a int, b text)")
            await cur.execute(f"INSERT INTO {table} VALUES (1, 'x')")
            sql = f"SELECT * FROM {table}"
            assert asyncapi._SHAPES.get(sql.encode()) is None
            assert await rows(conn, sql) == [[1, "x"]]
            assert asyncapi._SHAPES[sql.encode()].sig is not None, "the first run did not remember the columns"
            assert await rows(conn, sql) == [[1, "x"]]
            await cur.execute(f"ALTER TABLE {table} ADD COLUMN c int DEFAULT 5")
            assert await rows(conn, sql) == [[1, "x", 5]]
            await cur.execute(f"ALTER TABLE {table} DROP COLUMN b")
            assert await rows(conn, sql) == [[1, 5]]
            await cur.execute(f"DROP TABLE {table}")
        finally:
            await conn.close()

    qa_support.run(body(), 60)


# -- the listener-trust cache ----------------------------------------------------------------------------------


def _engine():
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401

    return create_async_engine("postgresql+pgflowrs_async://u:p@127.0.0.1:1/none")


def _group(engine):
    sync = engine.sync_engine
    return sync, session._ListenerGroup(sync.dispatch, ("before_cursor_execute", "after_cursor_execute"), False)


def _untrusted(*args, **kw) -> None:  # defined in this module: not a trusted one
    return None


def test_a_listener_added_or_removed_changes_the_verdict() -> None:
    engine = _engine()
    sync, group = _group(engine)
    assert group.trusted() is True
    event.listen(sync, "before_cursor_execute", _untrusted)
    try:
        assert group.trusted() is False, "a listener added after the verdict was not noticed"
    finally:
        event.remove(sync, "before_cursor_execute", _untrusted)
    assert group.trusted() is True, "a listener that was removed still counts"


def test_a_second_listener_in_a_collection_that_already_has_one_is_noticed() -> None:
    engine = _engine()
    sync, group = _group(engine)

    def trusted_one(*args, **kw) -> None:
        return None

    session.trust_listener(trusted_one)
    event.listen(sync, "before_cursor_execute", trusted_one)
    try:
        assert group.trusted() is True
        event.listen(sync, "before_cursor_execute", _untrusted)  # same collection object, new contents
        assert group.trusted() is False
        event.remove(sync, "before_cursor_execute", _untrusted)
        assert group.trusted() is True
    finally:
        event.remove(sync, "before_cursor_execute", trusted_one)


def test_trusting_a_listener_changes_a_cached_verdict() -> None:
    engine = _engine()
    sync, group = _group(engine)

    def later_trusted(*args, **kw) -> None:
        return None

    event.listen(sync, "before_cursor_execute", later_trusted)
    assert group.trusted() is False
    session.trust_listener(later_trusted)
    assert group.trusted() is True, "a verdict was kept after the listener was declared trusted"


def test_a_listener_on_the_engine_class_is_noticed_by_an_engine_that_had_none() -> None:
    from sqlalchemy.engine import Engine

    engine = _engine()
    sync, group = _group(engine)
    assert group.trusted() is True
    event.listen(Engine, "before_cursor_execute", _untrusted)  # global: reaches every engine through parent_listeners
    try:
        assert group.trusted() is False, "a class-level listener was not noticed"
    finally:
        event.remove(Engine, "before_cursor_execute", _untrusted)
    assert group.trusted() is True


def test_the_verdict_is_cached_until_something_changes(monkeypatch) -> None:
    engine = _engine()
    sync, group = _group(engine)
    evaluations = []
    evaluate = session._ListenerGroup._evaluate

    def counting(self):
        evaluations.append(1)
        return evaluate(self)

    monkeypatch.setattr(session._ListenerGroup, "_evaluate", counting)
    for _ in range(5):
        group.trusted()
    assert len(evaluations) == 1, f"the verdict was worked out {len(evaluations)} times for an unchanged engine"
    event.listen(sync, "before_cursor_execute", _untrusted)
    try:
        group.trusted()
        group.trusted()
        assert len(evaluations) == 2
    finally:
        event.remove(sync, "before_cursor_execute", _untrusted)


def test_a_connection_event_listener_of_the_application_is_never_trusted() -> None:
    """A ``checkout`` / ``connect`` listener may ``SET`` session state: the fast connections do not run it, so it must rule the fast path out."""
    engine = _engine()
    sync = engine.sync_engine
    group = session._ListenerGroup(sync.pool.dispatch, session._CONNECTION_EVENTS, True)  # pool events: engine.pool.dispatch
    assert group.trusted() is True, "the listeners SQLAlchemy and pgflowrs install themselves are trusted"
    event.listen(sync, "checkout", _untrusted)
    try:
        assert group.trusted() is False
    finally:
        event.remove(sync, "checkout", _untrusted)
    assert group.trusted() is True
