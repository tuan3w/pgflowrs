"""``pgflowrs._lib``: finding the cdylib, and reading what the engine returns."""

from __future__ import annotations

import ctypes
import ctypes.util
import importlib
import pathlib

import pytest

# `pgflowrs._lib` as an attribute is the function the package imports from it
_lib = importlib.import_module("pgflowrs._lib")


@pytest.fixture()
def tree(tmp_path: pathlib.Path, monkeypatch):
    """A fake package directory: ``<tmp>/pkg/pgflowrs/_lib.py`` is where ``_find_lib`` looks from."""
    here = tmp_path / "pkg" / "pgflowrs"
    here.mkdir(parents=True)
    monkeypatch.setattr(_lib, "__file__", str(here / "_lib.py"))
    monkeypatch.delenv("PGFLOWRS_LIB", raising=False)
    monkeypatch.setattr(_lib.ctypes.util, "find_library", lambda name: None)
    return here


def touch(path: pathlib.Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    return str(path)


def test_the_environment_variable_wins(tree, tmp_path, monkeypatch) -> None:
    explicit = touch(tmp_path / "elsewhere" / "lib.so")
    touch(tree / "libsqlahydrate.so")
    monkeypatch.setenv("PGFLOWRS_LIB", explicit)
    assert _lib._find_lib() == explicit


def test_a_missing_environment_path_is_skipped(tree, monkeypatch) -> None:
    beside = touch(tree / "libsqlahydrate.so")
    monkeypatch.setenv("PGFLOWRS_LIB", str(tree / "no" / "such.so"))
    assert _lib._find_lib() == beside


def test_an_empty_environment_variable_is_ignored(tree, monkeypatch) -> None:
    beside = touch(tree / "libsqlahydrate.so")
    monkeypatch.setenv("PGFLOWRS_LIB", "")
    assert _lib._find_lib() == beside


def test_candidates_are_tried_beside_the_package_then_port_then_target(tree) -> None:
    root = tree.parent
    target = touch(root / "target" / "release" / "libsqlahydrate.so")
    assert _lib._find_lib() == target
    port = touch(root / "port" / "target" / "release" / "libsqlahydrate.so")
    assert _lib._find_lib() == port
    beside = touch(tree / "libsqlahydrate.so")
    assert _lib._find_lib() == beside


def test_the_system_library_is_the_last_resort(tree, monkeypatch) -> None:
    asked = []
    monkeypatch.setattr(_lib.ctypes.util, "find_library", lambda name: asked.append(name) or "libfound.so")
    assert _lib._find_lib() == "libfound.so"
    assert asked == ["sqlahydrate"]


def test_nothing_found_is_an_error_that_names_the_fix(tree) -> None:
    with pytest.raises(RuntimeError, match="PGFLOWRS_LIB"):
        _lib._find_lib()


def test_lib_is_loaded_once_and_its_signatures_declared() -> None:
    first = _lib._lib()
    assert _lib._lib() is first
    assert _lib._LIB is first and _lib._LIB_PATH
    assert first.ffi_free_string.restype is None
    assert first.ffi_conn_submit.restype is ctypes.c_int


class Freed:
    def __init__(self) -> None:
        self.pointers: list[int] = []

    def ffi_free_string(self, ptr: int) -> None:
        self.pointers.append(ptr)


def test_take_copies_the_string_and_frees_it_even_when_the_copy_fails(monkeypatch) -> None:
    buf = ctypes.create_string_buffer(b"payload")
    address = ctypes.addressof(buf)
    lib = Freed()
    assert _lib._take(lib, address) == b"payload"
    assert lib.pointers == [address]
    lib = Freed()
    assert _lib._take(lib, None) == b"" and _lib._take(lib, 0) == b"" and lib.pointers == []
    monkeypatch.setattr(_lib.ctypes, "string_at", lambda ptr: (_ for _ in ()).throw(MemoryError("x")))
    with pytest.raises(MemoryError):
        _lib._take(lib, address)
    assert lib.pointers == [address]


def test_exec_calls_the_function_with_its_arguments_and_returns_its_string() -> None:
    buf = ctypes.create_string_buffer(b'{"ok":1}')
    lib = Freed()
    seen = []

    def fn(*args):
        seen.append(args)
        return ctypes.addressof(buf)

    assert _lib._exec(lib, fn, 1, b"two") == b'{"ok":1}'
    assert seen == [(1, b"two")] and lib.pointers == [ctypes.addressof(buf)]


def test_view_copies_a_small_result_and_views_a_large_one() -> None:
    assert _lib._VIEW_MIN == 1 << 18
    small = ctypes.create_string_buffer(b"x" * 100)
    got = _lib._view(ctypes.addressof(small), 100)
    assert type(got) is bytes and got == b"x" * 100
    for size in (_lib._VIEW_MIN - 1, _lib._VIEW_MIN, _lib._VIEW_MIN + 7):
        big = ctypes.create_string_buffer(size + 1)
        big.raw = bytes(range(256)) * ((size + 1) // 256) + bytes((size + 1) % 256)
        got = _lib._view(ctypes.addressof(big), size)
        assert bytes(got) == big.raw[:size]
        assert isinstance(got, memoryview) == (size >= _lib._VIEW_MIN), size
        if isinstance(got, memoryview):
            assert got.format == "B" and len(got) == size and got.itemsize == 1
    assert _lib._view(None, 10) == b"" and _lib._view(0, 10) == b""


def test_finish_views_what_the_engine_renders() -> None:
    buf = ctypes.create_string_buffer(b"rendered!!")

    class Lib:
        def ffi_conn_finish(self, handle, size_ref):
            assert handle == "h"
            size = ctypes.cast(size_ref, ctypes.POINTER(ctypes.c_size_t))
            size[0] = 8
            return ctypes.addressof(buf)

    assert _lib._finish(Lib(), "h") == b"rendered"
