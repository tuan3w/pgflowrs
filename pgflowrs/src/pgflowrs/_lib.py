"""The ctypes loader for libsqlahydrate.so.

One shared CDLL per process, with the FFI signatures declared once. The
engine's entry points return NUL-terminated JSON allocated by the Rust side;
this module owns finding, declaring and freeing them so callers never leak a
buffer: every string-returning call goes through `_exec`, which copies the
JSON into Python and releases the C allocation before returning.
"""

from __future__ import annotations

import ctypes
import ctypes.util
import os
from pathlib import Path
from typing import Any

_LIB: ctypes.CDLL | None = None
_LIB_PATH: str | None = None


def _find_lib() -> str:
    """Locate libsqlahydrate.so: explicit env, then the built tree, then system."""
    env = os.environ.get("PGFLOWRS_LIB")
    if env and Path(env).exists():
        return env
    here = Path(__file__).resolve().parent
    candidates = [
        here / "libsqlahydrate.so",
        here.parent / "port" / "target" / "release" / "libsqlahydrate.so",
        here.parent / "target" / "release" / "libsqlahydrate.so",
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    found = ctypes.util.find_library("sqlahydrate")
    if found:
        return found
    raise RuntimeError(
        "libsqlahydrate.so not found; set PGFLOWRS_LIB or build the Rust crate"
    )


def _lib() -> ctypes.CDLL:
    """Return the process-wide CDLL, declaring its signatures on first use."""
    global _LIB, _LIB_PATH
    if _LIB is None:
        _LIB_PATH = _find_lib()
        _LIB = ctypes.CDLL(_LIB_PATH)
        _declare(_LIB)
    return _LIB


def _declare(lib: ctypes.CDLL) -> None:
    """Declare the FFI signatures once.

    String-returning functions use ``c_void_p`` restypes: ctypes' ``c_char_p``
    would copy the string and drop the pointer, leaking the Rust allocation.
    With ``c_void_p`` the caller reads the buffer (`_exec`) and frees it.
    """
    lib.ffi_conn_connect.restype = ctypes.c_void_p
    lib.ffi_conn_connect.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_char_p),
    ]
    lib.ffi_conn_exec_query.restype = ctypes.c_void_p
    lib.ffi_conn_exec_query.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.ffi_conn_exec_many.restype = ctypes.c_void_p
    lib.ffi_conn_exec_many.argtypes = lib.ffi_conn_exec_query.argtypes
    lib.ffi_conn_submit.restype = ctypes.c_int
    lib.ffi_conn_submit.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
    ]
    lib.ffi_conn_submit_pipeline.restype = ctypes.c_int
    lib.ffi_conn_submit_pipeline.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_int,
    ]
    lib.ffi_conn_submit_independent.restype = ctypes.c_int
    lib.ffi_conn_submit_independent.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.ffi_conn_submit_json.restype = ctypes.c_int
    lib.ffi_conn_submit_json.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
    ]
    lib.ffi_conn_submit_pipeline_json.restype = ctypes.c_int
    lib.ffi_conn_submit_pipeline_json.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
    ]
    lib.ffi_conn_finish.restype = ctypes.c_void_p
    lib.ffi_conn_finish.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t)]
    lib.ffi_conn_free.restype = None
    lib.ffi_conn_free.argtypes = [ctypes.c_void_p]
    # The combined entry points are called on every statement: left without
    # ``argtypes`` (a ctypes call converts and checks every argument against them)
    # the call takes about a third less. Their callers pass ``c_void_p`` / ctypes
    # arrays for pointers and plain ints for the ``int`` parameters.
    lib.submit_io = lib["ffi_conn_submit_io"]
    lib.submit_io.restype = ctypes.c_int
    lib.feed_io = lib["ffi_conn_feed_io"]
    lib.feed_io.restype = ctypes.c_int
    lib.submit_pipeline_io = lib["ffi_conn_submit_pipeline_io"]
    lib.submit_pipeline_io.restype = ctypes.c_int
    lib.submit_independent_io = lib["ffi_conn_submit_independent_io"]
    lib.submit_independent_io.restype = ctypes.c_int
    lib.submit_json_io = lib["ffi_conn_submit_json_io"]
    lib.submit_json_io.restype = ctypes.c_int
    lib.submit_pipeline_json_io = lib["ffi_conn_submit_pipeline_json_io"]
    lib.submit_pipeline_json_io.restype = ctypes.c_int
    lib.ffi_batch_connect.restype = ctypes.c_void_p
    lib.ffi_batch_connect.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_char_p)]
    lib.ffi_batch_free.restype = None
    lib.ffi_batch_free.argtypes = [ctypes.c_void_p]
    lib.ffi_batch_exec_sql.restype = ctypes.c_void_p
    lib.ffi_batch_exec_sql.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.ffi_batch_exec_sql_params.restype = ctypes.c_void_p
    lib.ffi_batch_exec_sql_params.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.ffi_conn_open.restype = ctypes.c_void_p
    lib.ffi_conn_open.argtypes = lib.ffi_conn_connect.argtypes
    lib.ffi_conn_target.restype = ctypes.c_void_p
    lib.ffi_conn_target.argtypes = [ctypes.c_void_p]
    lib.ffi_conn_take_notices.restype = ctypes.c_void_p
    lib.ffi_conn_take_notices.argtypes = [ctypes.c_void_p]
    lib.ffi_conn_feed.restype = ctypes.c_int
    lib.ffi_conn_feed.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t]
    lib.ffi_conn_eof.restype = ctypes.c_int
    lib.ffi_conn_eof.argtypes = [ctypes.c_void_p]
    lib.ffi_conn_terminate.restype = ctypes.c_int
    lib.ffi_conn_terminate.argtypes = [ctypes.c_void_p]
    lib.ffi_conn_out.restype = ctypes.c_void_p
    lib.ffi_conn_out.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t)]
    lib.ffi_conn_result.restype = ctypes.c_void_p
    lib.ffi_conn_result.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t)]
    lib.ffi_conn_failure.restype = ctypes.c_void_p
    lib.ffi_conn_failure.argtypes = [ctypes.c_void_p]
    lib.ffi_conn_txn_status.restype = ctypes.c_int
    lib.ffi_conn_txn_status.argtypes = [ctypes.c_void_p]
    lib.ffi_batch_query_sql.restype = ctypes.c_void_p
    lib.ffi_batch_query_sql.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.ffi_batch_execute_script.restype = ctypes.c_void_p
    lib.ffi_batch_execute_script.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.ffi_free_string.restype = None
    lib.ffi_free_string.argtypes = [ctypes.c_void_p]


def _exec(lib: ctypes.CDLL, fn: Any, *args: Any) -> bytes:
    """Call a string-returning FFI function, read its JSON, free the buffer.

    The engine allocates the returned NUL-terminated string with Rust's
    allocator; `ffi_free_string` reclaims it. Reading with `string_at` copies
    the bytes into Python first, so freeing before returning is safe.
    """
    return _take(lib, fn(*args))


def _take(lib: ctypes.CDLL, ptr: int | None) -> bytes:
    """Copy the engine string at `ptr` into Python and free it."""
    if not ptr:
        return b""
    try:
        return ctypes.string_at(ptr)
    finally:
        lib.ffi_free_string(ptr)


# A result at least this long is handed to the parser in place (a view of the
# engine's buffer) instead of being copied: the copy costs more than the view's
# setup only for a large result.
_VIEW_MIN = 1 << 18


def _view(ptr: int | None, size: int) -> bytes | memoryview:
    """The engine result at `ptr` (`size` bytes, valid until the next call on the
    connection): a copy for a small one, a zero-copy view for a large one."""
    if not ptr:
        return b""
    if size >= _VIEW_MIN:
        return memoryview((ctypes.c_char * size).from_address(ptr)).cast("B")
    return ctypes.string_at(ptr, size)


def _finish(lib: ctypes.CDLL, handle: Any) -> bytes | memoryview:
    """Render a deferred result (a worker-thread call) and view it."""
    size = ctypes.c_size_t()
    ptr = lib.ffi_conn_finish(handle, ctypes.byref(size))
    return _view(ptr, size.value)


__all__ = [
    "Any",
    "_declare",
    "_exec",
    "_find_lib",
    "_finish",
    "_lib",
    "_take",
    "_view",
]
