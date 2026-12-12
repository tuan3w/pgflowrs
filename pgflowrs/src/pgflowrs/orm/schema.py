"""The schema layer: what the facade needs to know about a model, read once.

Models are ordinary SQLAlchemy declarative classes; SQLAlchemy is a dependency of
this layer and of the statement builders only (statements are compiled at prepare
time, never per call). :func:`model_info` reads ``Model.__table__`` and
``Model.__mapper__`` once per class and keeps the answer:

* the table's columns in table order (the order of records and JSON objects) by
  name, which equals the attribute key (a mapping that renames an attribute is
  refused: records and ``where`` are keyed by column name);
* the primary key;
* the relationships (``load`` names), with their target model;
* for ``find_json``, the columns whose values are ``Enum`` members and the
  function that gives each member's database label.

Python-side column defaults (``Column(default=...)``, ``onupdate=...``) are not
applied by the facade: only server defaults are (an ``INSERT`` that omits the
column lets the database fill it).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy import ARRAY, Enum
from sqlalchemy import exc as sa_exc
from sqlalchemy import inspect as sa_inspect

from .errors import OrmError

__all__ = ["ModelInfo", "model_info"]

_INFOS: dict[type, ModelInfo] = {}


class ModelInfo:
    """One model, as the planners read it."""

    __slots__ = (
        "by_name",
        "columns",
        "labels",
        "model",
        "name",
        "names",
        "pk",
        "pk_bind",
        "pk_columns",
        "relationships",
        "table",
    )

    def __init__(self, model: type) -> None:
        inspected = sa_inspect(model, raiseerr=False)
        if inspected is None or not hasattr(inspected, "mapper"):
            raise OrmError(f"{model!r} is not a mapped SQLAlchemy model")
        mapper = inspected.mapper
        table = mapper.local_table
        columns = []
        for column in table.columns:
            try:
                prop = mapper.get_property_by_column(column)
            except sa_exc.InvalidRequestError:
                continue  # a column the model does not map
            if prop.key != column.key:
                raise OrmError(
                    f"{model.__name__}.{prop.key} maps column {column.key!r}: the "
                    "attribute name must equal the column name"
                )
            columns.append(column)
        self.model = model
        self.name = model.__name__
        self.table = table
        self.columns = tuple(columns)
        self.names = tuple(column.key for column in columns)
        self.by_name = {column.key: column for column in columns}
        self.pk = tuple(column.key for column in mapper.primary_key)
        self.pk_columns = tuple(mapper.primary_key)
        self.pk_bind = f"w__{self.pk[0]}" if len(self.pk) == 1 else None
        self.relationships = dict(mapper.relationships.items())
        labels = {}
        for column in columns:
            fix = _label_of(column.type)
            if fix is not None:
                labels[column.key] = fix
        self.labels = labels

    def column(self, name: Any) -> Any:
        """The Core column called ``name``; ``ValueError`` for an unknown one."""
        try:
            return self.by_name[name]
        except (KeyError, TypeError):
            raise ValueError(f"{self.name} has no column {name!r}") from None

    def relationship(self, name: Any) -> Any:
        """The relationship called ``name``; ``ValueError`` for an unknown one."""
        try:
            return self.relationships[name]
        except (KeyError, TypeError):
            raise ValueError(f"{self.name} has no relationship {name!r}") from None


def _label_of(type_: Any) -> Callable[[Any], Any] | None:
    """The function that turns a value of this column type into its JSON form when
    that is not the Python value: an ``Enum`` member to its database label (also
    inside an array of enums). None when the value serialises as it is."""
    if isinstance(type_, Enum):
        label = type_._db_value_for_elem
        return lambda value: None if value is None else label(value)
    if isinstance(type_, ARRAY) and isinstance(type_.item_type, Enum):
        label = type_.item_type._db_value_for_elem

        def labels(items: Any) -> list[Any]:
            return [
                labels(item)
                if item.__class__ is list
                else (None if item is None else label(item))
                for item in items
            ]

        return lambda value: None if value is None else labels(value)
    return None


def model_info(model: type) -> ModelInfo:
    """The (cached) :class:`ModelInfo` of ``model``."""
    try:
        return _INFOS[model]
    except KeyError:
        pass
    except TypeError:
        raise OrmError(f"{model!r} is not a model class") from None
    info = _INFOS[model] = ModelInfo(model)
    return info
