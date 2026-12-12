"""pgflowrs: a fast PostgreSQL execution engine for Python.

Three surfaces over the same Rust engine (libsqlahydrate.so):

- `pgflowrs.dbapi` — a PEP 249 (DB-API 2.0) driver: `connect()`, `Connection`,
  `Cursor`, the exception hierarchy, `paramstyle = "pyformat"`. This is the
  product surface for applications and ORMs.
- `pgflowrs.asyncapi` — the native asyncio driver: the same SQL, placeholders
  and types as the DBAPI, every statement a real await (the FFI call runs in a
  worker thread), plus `Pool`/`create_pool`.
- `pgflowrs.Batch` — the scenario-engine surface: one connection, one private
  schema, raw SQL for the conformance harness.

The engine binds parameters with the types the server declared for each `$n`
placeholder, so a Python int binds as int2/int4/int8 to match the column and a
NUMERIC string binds in the base-10000 binary form the server expects.
"""

from __future__ import annotations

import ctypes
import json
from typing import Any

from ._lib import _exec, _lib
from .dbapi import _checked_dsn, _connect_failure

__all__ = [
    "SUPPORTS_TLS",
    "Batch",
    "BatchError",
    "__version__",
    "asyncapi",
    "connect",
    "dbapi",
]

from . import asyncapi, dbapi

__version__ = "0.9.0"

# The asyncio driver (``pgflowrs.asyncapi``, the ORM, the async SQLAlchemy dialect) speaks
# TLS; the synchronous driver (``pgflowrs.dbapi``, ``Batch``) does not and refuses it.
SUPPORTS_TLS = True

# The DBAPI and asyncio driver modules publish the package version too, so a
# SQLAlchemy dialect can retrieve it (its import_dbapi returns these modules).
dbapi.__version__ = __version__
asyncapi.__version__ = __version__


class BatchError(RuntimeError):
    """A SQL or connection error from the engine."""


class Batch:
    """One PostgreSQL connection with a private schema, for the batch's lifetime.

    The connection is owned by the Rust side (one tokio runtime per batch);
    Python drives it through the FFI. Closing the batch reclaims the schema.
    This is the scenario-engine surface; applications want `pgflowrs.dbapi`.
    """

    def __init__(self, dsn: str) -> None:
        dsn = _checked_dsn(dsn)
        lib = _lib()
        err = ctypes.c_char_p()
        handle = lib.ffi_batch_connect(dsn.encode("utf-8"), ctypes.byref(err))
        if not handle:
            message = err.value.decode("utf-8") if err.value else "connect failed"
            raise BatchError(_connect_failure(message, dsn))
        self._handle = handle
        self._lib = lib
        self._closed = False

    def __enter__(self) -> Batch:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if not self._closed:
            self._lib.ffi_batch_free(self._handle)
            self._closed = True

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001, S110 - best-effort cleanup in __del__
            pass

    def _check(self, raw: bytes) -> Any:
        """Parse a FFI JSON result; raise BatchError on an {"error":...} envelope."""
        text = raw.decode("utf-8") if raw else ""
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            return text
        if isinstance(value, dict) and "error" in value:
            raise BatchError(str(value["error"]))
        return value

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        """Run a query; return rows as a list of dicts (column name -> value)."""
        if params:
            raw = _exec(
                self._lib,
                self._lib.ffi_batch_exec_sql_params,
                self._handle,
                sql.encode("utf-8"),
                json.dumps(params).encode("utf-8"),
            )
        else:
            raw = _exec(
                self._lib,
                self._lib.ffi_batch_query_sql,
                self._handle,
                sql.encode("utf-8"),
            )
        result = self._check(raw)
        if isinstance(result, list):
            return result
        return []

    def exec_sql(self, sql: str, params: list[Any] | None = None) -> Any:
        """Run one statement (DML/DDL or a query); return rows or {"rows": N}.

        With `params`, the statement's `$n` placeholders are bound (the driver's
        binary encoding matches the column via the `$n::TYPE` cast the engine
        adds); without them the statement runs as-is.
        """
        if params:
            raw = _exec(
                self._lib,
                self._lib.ffi_batch_exec_sql_params,
                self._handle,
                sql.encode("utf-8"),
                json.dumps(params).encode("utf-8"),
            )
        else:
            raw = _exec(
                self._lib,
                self._lib.ffi_batch_exec_sql,
                self._handle,
                sql.encode("utf-8"),
            )
        return self._check(raw)

    def exec_script(self, script: str) -> None:
        """Run a multi-statement script (BEGIN + INSERTs) in one round-trip."""
        raw = _exec(
            self._lib,
            self._lib.ffi_batch_execute_script,
            self._handle,
            script.encode("utf-8"),
        )
        self._check(raw)


def connect(dsn: str) -> Batch:
    """Open a batch connection (the scenario-engine surface).

    For the PEP 249 driver, use `pgflowrs.dbapi.connect`.
    """
    return Batch(dsn)
