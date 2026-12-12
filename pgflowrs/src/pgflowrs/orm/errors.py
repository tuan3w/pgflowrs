"""Errors of :mod:`pgflowrs.orm`.

Everything the layers below raise (the driver's ``dbapi.Error``, SQLAlchemy's
``DBAPIError`` / ``StatementError`` that the prepared statements wrap it in) is
translated at the one place a statement is sent, so a caller only ever sees
:class:`OrmError`, :class:`IntegrityError` or ``ValueError`` (a call that names an
unknown column, relationship or operator, raised before anything is sent).
"""

from __future__ import annotations

from typing import Any

from .. import dbapi

__all__ = ["IntegrityError", "OrmError", "translate"]


class OrmError(Exception):
    """A database or ORM error. ``__cause__`` is the error of the layer below."""


class IntegrityError(OrmError):
    """A unique, foreign key, not null, check or exclusion constraint was violated
    (SQLSTATE class 23). In a transaction the transaction is aborted, as in
    PostgreSQL; the ``Orm`` itself stays usable."""


def translate(error: BaseException) -> OrmError:
    """The ``OrmError`` for an error raised by the driver or by SQLAlchemy's
    wrapper around it."""
    original: Any = getattr(error, "orig", None) or error
    if isinstance(original, dbapi.IntegrityError):
        return IntegrityError(str(original))
    return OrmError(str(original))
