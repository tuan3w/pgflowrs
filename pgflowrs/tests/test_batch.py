"""``pgflowrs.Batch``: the scenario-engine surface (one connection, a private schema).

Every call is checked against the rows it must leave in the schema, not against
the FFI plumbing, so a wrong argument or a dropped result changes the answer.
"""

from __future__ import annotations

import pytest

import pgflowrs
from pgflowrs import Batch, BatchError


@pytest.fixture()
def batch(dsn: str):
    b = pgflowrs.connect(dsn)
    try:
        yield b
    finally:
        b.close()


def test_connect_returns_an_open_batch(dsn: str) -> None:
    b = pgflowrs.connect(dsn)
    try:
        assert isinstance(b, Batch)
        assert b._closed is False
        assert b.query("SELECT 1 AS one") == [{"one": 1}]
    finally:
        b.close()


def test_connect_failures_are_batch_errors_with_the_reason() -> None:
    with pytest.raises(BatchError, match="connect"):
        pgflowrs.connect("postgresql://pgflowrs:pgflowrs@127.0.0.1:1/none")


def test_connect_to_a_missing_database_is_a_batch_error(dsn: str) -> None:
    missing = dsn.rsplit("/", 1)[0] + "/qa_no_such_database_zz"
    with pytest.raises(BatchError) as info:
        Batch(missing)
    assert str(info.value).startswith("connect:")


def test_context_manager_closes_and_close_is_idempotent(dsn: str) -> None:
    with Batch(dsn) as b:
        assert b._closed is False
        assert b.query("SELECT 2 AS two") == [{"two": 2}]
    assert b._closed is True
    b.close()
    assert b._closed is True


def test_close_frees_the_handle_once(dsn: str, monkeypatch) -> None:
    b = Batch(dsn)
    freed = []
    real = b._lib.ffi_batch_free
    monkeypatch.setattr(b, "_lib", type("L", (), {"ffi_batch_free": staticmethod(lambda h: freed.append(h) or real(h))})())
    handle = b._handle
    b.close()
    b.close()
    assert freed == [handle]


def test_exec_sql_without_params_reports_rows_and_returns_query_rows(batch: Batch) -> None:
    assert batch.exec_sql("CREATE TABLE t (a int, b text, c numeric)") == {"rows": 0}
    assert batch.exec_sql("INSERT INTO t VALUES (1, 'x', 2.5), (2, 'y', 3)") == {"rows": 2}
    assert batch.exec_sql("SELECT a FROM t ORDER BY a") == [{"a": 1}, {"a": 2}]
    assert batch.exec_sql("UPDATE t SET b = 'z' WHERE a = 2") == {"rows": 1}
    assert batch.exec_sql("DELETE FROM t") == {"rows": 2}


def test_exec_sql_with_params_binds_them_in_order(batch: Batch) -> None:
    batch.exec_sql("CREATE TABLE t (a int, b text, c numeric)")
    batch.exec_sql("INSERT INTO t VALUES ($1, $2, $3)", [1, "x", 2.5])
    batch.exec_sql("INSERT INTO t VALUES ($1, $2, $3)", [2, "y", 3])
    assert batch.query("SELECT a, b, c FROM t ORDER BY a") == [
        {"a": 1, "b": "x", "c": "2.5"},
        {"a": 2, "b": "y", "c": "3"},
    ]
    assert batch.exec_sql("SELECT b FROM t WHERE a = $1", [2]) == [{"b": "y"}]


def test_query_with_and_without_params(batch: Batch) -> None:
    batch.exec_sql("CREATE TABLE t (a int, b text)")
    batch.exec_sql("INSERT INTO t VALUES (1, 'p'), (2, 'q'), (3, 'r')")
    assert [r["a"] for r in batch.query("SELECT a FROM t ORDER BY a")] == [1, 2, 3]
    assert batch.query("SELECT b FROM t WHERE a = $1", [3]) == [{"b": "r"}]
    assert batch.query("SELECT b FROM t WHERE a > $1 AND b <> $2 ORDER BY a", [1, "q"]) == [{"b": "r"}]
    assert batch.query("SELECT b FROM t WHERE a = 1", []) == [{"b": "p"}]  # empty params: no binding
    assert batch.query("SELECT b FROM t WHERE a = 1", None) == [{"b": "p"}]


def test_query_of_a_statement_without_rows_is_an_empty_list(batch: Batch) -> None:
    assert batch.query("CREATE TABLE t (a int)") == []
    assert batch.query("INSERT INTO t VALUES (1)") == []
    assert batch.query("SELECT a FROM t") == [{"a": 1}]


def test_exec_script_runs_every_statement(batch: Batch) -> None:
    batch.exec_sql("CREATE TABLE t (a int)")
    assert batch.exec_script("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); INSERT INTO t VALUES (3)") is None
    assert batch.query("SELECT sum(a) AS s FROM t") == [{"s": 6}]


def test_exec_script_error_is_a_batch_error(batch: Batch) -> None:
    with pytest.raises(BatchError, match="nope"):
        batch.exec_script("SELECT nope")


@pytest.mark.parametrize("call", ["query", "exec_sql"])
@pytest.mark.parametrize("params", [None, []])
def test_sql_errors_are_batch_errors_with_the_server_message(batch: Batch, call: str, params) -> None:
    with pytest.raises(BatchError, match='relation "nope" does not exist'):
        getattr(batch, call)("SELECT * FROM nope", params)


def test_param_errors_are_batch_errors(batch: Batch) -> None:
    with pytest.raises(BatchError):
        batch.query("SELECT * FROM nope WHERE a = $1", [1])
    with pytest.raises(BatchError):
        batch.exec_sql("SELECT * FROM nope WHERE a = $1", [1])


def test_check_parses_envelopes() -> None:
    check = Batch._check
    assert check(None, b'[{"a": 1}]') == [{"a": 1}]
    assert check(None, b"not json") == "not json"
    assert check(None, b"") == ""
    assert check(None, b'{"rows": 3}') == {"rows": 3}
    assert check(None, b'"text"') == "text"
    with pytest.raises(BatchError) as info:
        check(None, b'{"error": "boom", "rows": 1}')
    assert str(info.value) == "boom"
    with pytest.raises(BatchError) as info:
        check(None, b'{"error": {"message": "m"}}')
    assert str(info.value) == "{'message': 'm'}"


def test_batches_are_isolated(dsn: str) -> None:
    """Each batch has a private schema: a table of one is not visible to another."""
    with Batch(dsn) as one, Batch(dsn) as two:
        one.exec_sql("CREATE TABLE only_here (a int)")
        one.exec_sql("INSERT INTO only_here VALUES (1)")
        with pytest.raises(BatchError):
            two.query("SELECT * FROM only_here")


def test_version_is_published_on_the_driver_modules() -> None:
    from pgflowrs import asyncapi, dbapi

    assert pgflowrs.__version__ == dbapi.__version__ == asyncapi.__version__
