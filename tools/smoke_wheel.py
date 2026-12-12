"""Smoke test of an installed pgflowrs wheel: the ORM works, and the native record builder is
off by default (pure Python decoders) and used only when asked for (PGFLOWRS_NATIVE=1).

    PGFLOWRS_SMOKE_DSN=postgresql://user:pw@host:port/db  python tools/smoke_wheel.py [expect-pure|expect-native]

``expect-pure`` (the default leg) runs with PGFLOWRS_NATIVE unset and checks the extension is not
loaded; ``expect-native`` runs with PGFLOWRS_NATIVE=1 and checks the packaged extension is in use.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import os
import sys
import uuid

from pgflowrs.orm import Orm
from sqlalchemy import DateTime, Integer, Numeric, String, Uuid, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

import pgflowrs
from pgflowrs import _native, sqlalchemy_pgflowrs  # noqa: F401


class Base(DeclarativeBase):
    pass


class Thing(Base):
    __tablename__ = "smoke_thing"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    ident = mapped_column(Uuid)
    price = mapped_column(Numeric(10, 2))
    at = mapped_column(DateTime(timezone=True))


async def main(expect: str) -> None:
    dsn = os.environ["PGFLOWRS_SMOKE_DSN"].replace("postgresql://", "postgresql+pgflowrs_async://", 1)
    engine = create_async_engine(dsn, pool_size=2)
    async with engine.begin() as conn:
        await conn.execute(text("DROP TABLE IF EXISTS smoke_thing"))
        await conn.run_sync(Base.metadata.create_all)
    orm = Orm(engine)
    try:
        when = datetime.datetime(2024, 1, 27, 19, 55, 50, tzinfo=datetime.UTC)
        rows = [
            {"id": i, "name": f"n{i}", "ident": uuid.UUID(int=i + 1), "price": decimal.Decimal(i) / 4, "at": when}
            for i in range(30)
        ]
        assert await orm.insert_many(Thing, rows) == 30
        for _ in range(4):  # the decoder of a shape is made on its second use
            got = await orm.find(Thing, order_by=["id"])
        assert len(got) == 30 and got[7].ident == uuid.UUID(int=8) and got[7].price == decimal.Decimal("1.75")
        assert got[7].at == when and got[7].at.tzinfo is datetime.UTC
        async with orm.transaction() as tx:
            await tx.insert(Thing, {"id": 100, "name": "tx"})
            assert (await tx.get(Thing, 100)).name == "tx"
        assert await orm.count(Thing) == 31
        used = any(getattr(plan.query, "_native", None) is not None for plan in orm._plans.values() if hasattr(plan, "query"))
        print(
            f"pgflowrs {pgflowrs.__version__} python {sys.version.split()[0]} native available={_native.available()} "
            f"used={used} reason={_native.unavailable_reason()!r}"
        )
        if expect == "expect-native":
            assert _native.available() and used, "the native record builder should be in use (PGFLOWRS_NATIVE=1)"
        elif expect == "expect-pure":
            assert not _native.available() and not used, "the native record builder should be off (the default)"
    finally:
        await orm.close()
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS smoke_thing"))
        await engine.dispose()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else ""))
print("ok")
