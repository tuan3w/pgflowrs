"""Stress test of the connection-state machine under the ORM facade and the raw driver.

What it pins down, on asyncio, on uvloop and with the eager task factory:

* a mixed workload of every ``Orm`` method (reads with relationships one to three
  levels deep, ``find_json``, writes, transactions that commit and roll back,
  constraint violations on purpose) under ``asyncio.gather`` on ONE ``Orm``. Every
  task owns disjoint keys, so each of its reads is exactly predictable from a model
  kept in Python; the model is compared with a psycopg2 ``SELECT`` at the end;
* random cancellations (``wait_for`` with tiny timeouts, cancels after a number of
  loop turns, whole tasks cancelled, a cancel on the first / middle / last statement of
  a coalesced flight, during a transaction's body, commit and rollback, of a
  ``find_json`` / relationship flight, with a task queued behind another on one
  connection): afterwards no backend is busy or ``idle in transaction``, the pool is
  within its size, later reads return exactly their own rows, the writes that returned
  are durable and a cancelled one is all or nothing;
* ordering: one task's calls are strictly ordered however many others hammer the
  connections, the statements of one transaction are serialised, 40 transactions on a
  pool of 8 do not deadlock, a failed statement of a coalesced flight neither poisons
  the others nor reaches another caller;
* coalescing really happens (the flights are counted at the one engine entry the
  facade sends them through) also while the connections are held busy by ``pg_sleep``;
* the raw driver (connection, pool, cursor, ``pipeline``, ``run_pipelined``, prepared
  queries) with cancellations: a connection stays usable, never returns another
  statement's rows, and one released after a cancel is reusable.

Every verdict message carries the seed. ``PGFLOWRS_STRESS_SEED`` fixes it,
``PGFLOWRS_STRESS_SECONDS`` makes the runs longer (the number of rounds scales with it).
"""

# B023: the closures built in loops below are awaited before the loop moves on
# ruff: noqa: B023
import asyncio
import gc
import json
import os
import random
import threading
import time
from collections import namedtuple

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from psycopg2.extras import execute_values
from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Integer,
    String,
    bindparam,
    cast,
    create_engine,
    func,
    literal_column,
    select,
    text,
)
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column, relationship

from pgflowrs import asyncapi
from pgflowrs.orm import IntegrityError, Orm, OrmError
from pgflowrs.prepared import prepare, run_pipelined

SEED = int(os.environ.get("PGFLOWRS_STRESS_SEED", "20260610"))
SECONDS = float(os.environ.get("PGFLOWRS_STRESS_SECONDS", "0") or 0)
SCALE = max(1.0, SECONDS / 25.0)


def rounds(base):
    return max(1, int(base * SCALE))


class Base(DeclarativeBase):
    pass


class Owner(Base):
    __tablename__ = "ost_owner"
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    name = mapped_column(String, nullable=False)
    marker = mapped_column(String, nullable=False)
    accounts = relationship("Account", back_populates="owner")


class Account(Base):
    __tablename__ = "ost_account"
    __table_args__ = (CheckConstraint("balance >= 0", name="ost_account_balance"),)
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    owner_id = mapped_column(ForeignKey("ost_owner.id"))
    email = mapped_column(String, nullable=False, unique=True)
    balance = mapped_column(Integer, nullable=False, server_default=text("0"))
    label = mapped_column(String, server_default=text("'dflt'"))
    marker = mapped_column(String, nullable=False)
    owner = relationship("Owner", back_populates="accounts")
    items = relationship("Item", back_populates="account")


class Item(Base):
    __tablename__ = "ost_item"
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    account_id = mapped_column(ForeignKey("ost_account.id"))
    sku = mapped_column(String, nullable=False)
    qty = mapped_column(Integer)
    marker = mapped_column(String, nullable=False)
    account = relationship("Account", back_populates="items")
    tags = relationship("Tag", back_populates="item")


class Tag(Base):
    __tablename__ = "ost_tag"
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    item_id = mapped_column(ForeignKey("ost_item.id"))
    name = mapped_column(String)
    marker = mapped_column(String, nullable=False)
    item = relationship("Item", back_populates="tags")


MODELS = {"owner": Owner, "account": Account, "item": Item, "tag": Tag}
TABLES = tuple(MODELS)
COLUMNS = {
    name: [column.key for column in model.__table__.columns]
    for name, model in MODELS.items()
}
REL = {
    "owner": {"accounts": ("account", "owner_id", True)},
    "account": {
        "owner": ("owner", "owner_id", False),
        "items": ("item", "account_id", True),
    },
    "item": {
        "account": ("account", "account_id", False),
        "tags": ("tag", "item_id", True),
    },
    "tag": {"item": ("item", "item_id", False)},
}
LOADS = (
    {"accounts": {}},
    {"accounts": {"items": {}}},
    {"accounts": {"items": {"tags": {}}}},
)
LANE = 128  # ids a lane may use in each table; the last one is never inserted
FIRST = 1_000_000  # lanes start above the shared rows
LABELS = ("a", "é✓", "q\"uo'te", "back\\slash", "", "x y")
COMMON_OWNERS = 6
COMMON_PER_OWNER = 12  # accounts: 72 distinct keys for the "64 gets" probe
BIG_OWNER = 100_000  # its accounts are BIG_OWNER + 1 ... BIG_OWNER + BIG_ROWS
BIG_ROWS = 4000


def _sync_url(dsn):
    return dsn.replace("postgresql://", "postgresql+psycopg2://", 1)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


# -- environment ----------------------------------------------------------------------


SLOW_COMMIT = [
    # a tag named like this makes the COMMIT of its transaction take ~40 ms: a window to
    # cut a transaction in its commit
    """
    CREATE FUNCTION ost_slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        IF NEW.name = 'slow-commit' THEN PERFORM pg_sleep(0.04); END IF;
        RETURN NULL;
    END $$
    """,
    """
    CREATE CONSTRAINT TRIGGER ost_slow_commit AFTER INSERT ON ost_tag
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ost_slow_commit()
    """,
]


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(_sync_url(dsn), connect_args={"application_name": "oracle"})
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        conn.execute(text("DROP FUNCTION IF EXISTS ost_slow_commit() CASCADE"))
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        for statement in SLOW_COMMIT:
            conn.execute(text(statement))
    yield engine
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        conn.execute(text("DROP FUNCTION IF EXISTS ost_slow_commit() CASCADE"))
    engine.dispose()


@pytest.fixture()
def raw(dsn, schema):
    """The ground truth: a psycopg2 autocommit connection (``application_name``
    ``oracle``, which the backend counts leave out)."""
    conn = psycopg2.connect(dsn, application_name="oracle")
    conn.autocommit = True
    conn.cursor().execute(
        "SET lock_timeout = '15s'"
    )  # a leaked transaction fails, not hangs
    try:
        yield conn
    finally:
        conn.close()


class Mem:
    """The rows of the four tables as plain dicts by id. The shared rows also carry
    ``big``: one owner with ``BIG_ROWS`` accounts."""

    __slots__ = (*TABLES, "big")

    def __init__(self):
        self.big = None
        for name in TABLES:
            setattr(self, name, {})

    def fork(self):
        other = Mem()
        for name in TABLES:
            setattr(other, name, dict(getattr(self, name)))
        return other

    def __eq__(self, other):
        return all(getattr(self, n) == getattr(other, n) for n in TABLES)

    __hash__ = None

    def __repr__(self):
        return (
            "Mem(" + ", ".join(f"{n}={sorted(getattr(self, n))}" for n in TABLES) + ")"
        )

    def rows(self, name):
        table = getattr(self, name)
        return [table[key] for key in sorted(table)]

    def put(self, name, row):
        after = self.fork()
        getattr(after, name)[row["id"]] = row
        return after

    def put_many(self, name, rows):
        after = self.fork()
        for row in rows:
            getattr(after, name)[row["id"]] = row
        return after

    def drop(self, name, key):
        after = self.fork()
        del getattr(after, name)[key]
        return after

    def count(self):
        return sum(len(getattr(self, name)) for name in TABLES)


def load_mem(raw, low=None, high=None):
    """The rows with ids in ``[low, high]`` (all when ``low`` is None), read by psycopg2."""
    mem = Mem()
    cur = raw.cursor()
    for name in TABLES:
        cols = ", ".join(COLUMNS[name])
        if low is None:
            cur.execute(f"SELECT {cols} FROM ost_{name} ORDER BY id")
        else:
            cur.execute(
                f"SELECT {cols} FROM ost_{name} WHERE id BETWEEN %s AND %s ORDER BY id",
                (low, high),
            )
        table = getattr(mem, name)
        for values in cur.fetchall():
            row = dict(zip(COLUMNS[name], values))
            table[row["id"]] = row
    return mem


def reset(raw):
    """Empty tables, then the rows every task may read (ids below ``FIRST``)."""
    cur = raw.cursor()
    cur.execute("TRUNCATE ost_tag, ost_item, ost_account, ost_owner")
    owners, accounts, items, tags = [], [], [], []
    for o in range(1, COMMON_OWNERS + 1):
        owners.append((o, f"common-{o}", "common"))
        for k in range(1, COMMON_PER_OWNER + 1):
            acc = o * 1000 + k
            accounts.append(
                (acc, o, f"common-{acc}@x", acc % 97, LABELS[acc % 6], "common")
            )
            for j in range(2):
                item = len(items) + 1
                items.append((item, acc, f"sku-{item}", None if j else item, "common"))
                for t in range(2):
                    tags.append((len(tags) + 1, item, f"tag-{t}é", "common"))
    execute_values(cur, "INSERT INTO ost_owner VALUES %s", owners)
    execute_values(cur, "INSERT INTO ost_account VALUES %s", accounts)
    execute_values(cur, "INSERT INTO ost_item VALUES %s", items)
    execute_values(cur, "INSERT INTO ost_tag VALUES %s", tags)
    # one owner with many accounts: a result big enough for the engine to render it
    # on a worker thread while other statements wait
    execute_values(
        cur, "INSERT INTO ost_owner VALUES %s", [(BIG_OWNER, "big", "common")]
    )
    execute_values(
        cur,
        "INSERT INTO ost_account VALUES %s",
        [
            (
                BIG_OWNER + 1 + k,
                BIG_OWNER,
                f"big-{k}@x",
                k % 1000,
                LABELS[k % 6],
                "common",
            )
            for k in range(BIG_ROWS)
        ],
        page_size=1000,
    )
    common = load_mem(raw, 0, BIG_OWNER - 1)
    common.big = load_mem(raw, BIG_OWNER, FIRST - 1)
    return common


def backends(raw):
    cur = raw.cursor()
    cur.execute(
        "SELECT state, count(*), max(query) FROM pg_stat_activity "
        "WHERE datname = current_database() AND backend_type = 'client backend' "
        "AND pid <> pg_backend_pid() AND application_name <> 'oracle' GROUP BY state"
    )
    return cur.fetchall()


async def wait_idle(raw, ctx, timeout=10.0):
    """Every backend of the database (the observers aside) idle: no statement
    running, nothing ``idle in transaction``."""
    deadline = time.monotonic() + timeout
    while True:
        states = backends(raw)
        if all(state == "idle" for state, _, _ in states):
            return sum(count for _, count, _ in states)
        if time.monotonic() > deadline:
            raise AssertionError(f"{ctx}: backends not idle after {timeout}s: {states}")
        await asyncio.sleep(0.01)


class Peak:
    """Samples the number of backends of the database from a thread."""

    def __init__(self, dsn):
        self.conn = psycopg2.connect(dsn, application_name="oracle")
        self.conn.autocommit = True
        self.peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, sum(c for _, c, _ in backends(self.conn)))
            time.sleep(0.004)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()
        self.conn.close()


class Flights:
    """What the facade sent through ``execute_independent_payload``: the number of
    statements of every coalesced flight."""

    def __init__(self):
        self.sizes = []

    @property
    def statements(self):
        return sum(self.sizes)

    @property
    def biggest(self):
        return max(self.sizes, default=0)

    def shared(self):
        return sum(1 for size in self.sizes if size > 1)


@pytest.fixture(autouse=True)
def flights(monkeypatch):
    stats = Flights()
    original = asyncapi._ConnState.execute_independent_payload

    async def counted(self, payload):
        stats.sizes.append(len(json.loads(payload)))
        return await original(self, payload)

    monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", counted)
    return stats


LOOPS = ["asyncio", "uvloop", "asyncio-eager", "uvloop-eager"]
# asyncapi's ``_ConnState._abort`` fails the future a cut statement's successor waits
# on, which nobody retrieves; it already did before the campaign and depends on when a
# connection closes. Only ``test_closing_a_connection_leaves_no_unretrieved_future``
# (strict) holds the library to it, every other test tolerates exactly this one.
KNOWN_NOISE = (
    "Future exception was never retrieved",
    "InterfaceError('connection is closed')",
)


def _eager_task_factory(loop, coro, *, name=None, context=None, **kwargs):
    """What ``asyncio.eager_task_factory`` does, taking the ``eager_start`` keyword that
    uvloop passes to a task factory (the stdlib's factory does not accept it)."""
    return asyncio.Task(coro, loop=loop, name=name, context=context, eager_start=True)


@pytest.fixture(params=LOOPS)
def loop_run(request):
    """``loop_run(main)``: run the coroutine function in a fresh loop of the kind."""
    kind = request.param
    if kind.endswith("eager") and not hasattr(asyncio, "eager_task_factory"):
        pytest.skip("the eager task factory needs Python 3.12+")
    if kind.startswith("uvloop"):
        pytest.importorskip("uvloop")

    def go(main, strict=False):
        async def wrapped():
            loop = asyncio.get_running_loop()
            if kind.endswith("eager"):
                factory = (
                    _eager_task_factory
                    if kind.startswith("uvloop")
                    else asyncio.eager_task_factory
                )
                loop.set_task_factory(factory)
            problems = []
            loop.set_exception_handler(lambda _loop, context: problems.append(context))
            result = await main()
            gc.collect()  # a future nobody retrieved reports itself when it is freed
            await asyncio.sleep(0.01)
            reported = [
                (c.get("message"), repr(c.get("exception")))
                for c in problems
                if strict or (c.get("message"), repr(c.get("exception"))) != KNOWN_NOISE
            ]
            assert not reported, f"the loop's exception handler was called: {reported}"
            return result

        try:
            if kind.startswith("uvloop"):
                import uvloop

                return uvloop.run(wrapped())
            return asyncio.run(wrapped())
        except Exception as error:
            if hasattr(error, "add_note"):
                error.add_note(f"[stress seed={SEED} scale={SCALE} loop={kind}]")
            raise

    return go


@pytest.fixture()
def run(loop_run, dsn, schema):
    """``run(scenario, pool_size=4)``: ``scenario(orm)`` on a fresh Orm."""

    def go(scenario, pool_size=4):
        async def main():
            engine = create_async_engine(
                _async_url(dsn), pool_size=pool_size, max_overflow=0
            )
            orm = Orm(engine)
            try:
                return await scenario(orm)
            finally:
                await orm.close()
                await engine.dispose()

        return loop_run(main)

    return go


def ctx_of(test, *parts):
    return f"[{test} seed={SEED} {' '.join(str(p) for p in parts)}]"


# -- the model and the expectations ---------------------------------------------------------


def nested(mem, table, row, load):
    """``row`` as a record's ``_asdict()``: loaded relationships nested under their names."""
    out = dict(row)
    for name, sub in (load or {}).items():
        target, column, many = REL[table][name]
        if many:
            out[name] = [
                nested(mem, target, child, sub)
                for child in mem.rows(target)
                if child[column] == row["id"]
            ]
        else:
            parent = getattr(mem, target).get(row[column])
            out[name] = None if parent is None else nested(mem, target, parent, sub)
    return out


def matches(row, conds):
    """The SQL meaning of the facade's ``where`` (NULL never satisfies a comparison)."""
    for column, cond in conds.items():
        value = row[column]
        if cond is None:
            ok = value is None
        else:
            op, arg = cond if isinstance(cond, tuple) else ("eq", cond)
            if value is None:
                ok = False
            elif op == "eq":
                ok = value == arg
            elif op == "ne":
                ok = value != arg
            elif op == "ge":
                ok = value >= arg
            elif op == "lt":
                ok = value < arg
            elif op == "in":
                ok = value in arg
            else:
                raise AssertionError(op)
        if not ok:
            return False
    return True


def ordered(rows, order_by):
    terms = [(t.lstrip("-"), t.startswith("-")) for t in order_by or ()]
    return sorted(
        rows,
        key=lambda r: (
            tuple(-r[c] if desc else r[c] for c, desc in terms),
            r["id"],
        ),
    )


def window(rows, limit, offset):
    rows = rows[offset or 0 :]
    return rows if limit is None else rows[:limit]


Op = namedtuple("Op", "label call verify after aborts")
# call(runner) -> awaitable; verify(result) -> (got, want); after: the model after
# the call (the same object when nothing changes); aborts: a server error that aborts
# a transaction


class Lane:
    """A slice of ids of one task: one owner and what hangs below it."""

    def __init__(self, base, marker):
        self.base = base
        self.marker = marker
        self.owner = base
        self.mem = Mem()
        self.used = 1
        self.pending = None  # (before, after or None) while a write may be in flight
        self.trail = []  # what ran on this lane, with the cancellation aimed at it

    def history(self):
        """The last operations of this lane, for a failure message: a flaky failure in CI
        is only explainable when it says what ran before it."""
        return " | ".join(self.trail[-14:])

    def new_id(self):
        key = self.base + self.used
        self.used += 1
        return key

    @property
    def ghost(self):
        return self.base + LANE - 1

    def full(self):
        return self.used > LANE - 30


class Slot:
    def __init__(self, index, seed, common):
        self.index = index
        self.marker = f"m{index}"
        self.rnd = random.Random(seed)
        self.common = common
        self.lanes = []
        self.new_lane()

    def new_lane(self):
        base = FIRST + (self.index * 1024 + len(self.lanes)) * LANE
        lane = Lane(base, self.marker)
        self.lanes.append(lane)
        return lane

    def current(self):
        lane = self.lanes[-1]
        if lane.pending is not None or lane.full():
            lane = self.new_lane()
        return lane


def failing(make):
    async def call(runner):
        try:
            await make(runner)
        except Exception as error:  # noqa: BLE001  the call is meant to fail
            return error
        return None

    return call


CAST_BAD = None  # prepared once per Orm: SELECT CAST(:s AS INTEGER)
SLEEPQ = None


def row_of(record):
    return None if record is None else record._asdict()


class Gen:
    """Draws one operation on a lane's model; every operation knows what it must return."""

    def __init__(self, slot, lane, mem, rnd, tx, env):
        self.slot, self.lane, self.mem, self.rnd, self.tx, self.env = (
            slot,
            lane,
            mem,
            rnd,
            tx,
            env,
        )

    # -- helpers
    def pick(self, table):
        rows = getattr(self.mem, table)
        return self.rnd.choice(sorted(rows)) if rows else None

    def conds(self):
        rnd, lane = self.rnd, self.lane
        conds = {"owner_id": lane.owner}
        roll = rnd.random()
        if roll < 0.2:
            conds["balance"] = ("ge", rnd.randint(0, 400))
        elif roll < 0.4:
            conds["balance"] = ("lt", rnd.randint(0, 400))
        elif roll < 0.5:
            ids = [self.pick("account"), lane.ghost, self.pick("account")]
            conds["id"] = ("in", [k for k in ids if k is not None])
        elif roll < 0.6:
            conds["label"] = None
        elif roll < 0.7:
            conds["label"] = ("ne", rnd.choice(LABELS))
        return conds

    def account_values(self, with_label=None):
        rnd, lane = self.rnd, self.lane
        key = lane.new_id()
        row = {
            "id": key,
            "owner_id": lane.owner,
            "email": f"{lane.marker}-{key}@x",
            "balance": rnd.randint(0, 500),
            "label": "dflt",
            "marker": lane.marker,
        }
        values = dict(row)
        if with_label is None:
            with_label = rnd.random() < 0.6
        if with_label:
            row["label"] = values["label"] = rnd.choice(LABELS + (None,))
        else:
            del values["label"]
        return values, row

    # -- operations
    def owner_insert(self):
        lane = self.lane
        row = {"id": lane.owner, "name": f"owner-{lane.marker}é", "marker": lane.marker}

        async def call(r):
            return await r.insert(Owner, dict(row))

        return Op(
            "insert owner",
            call,
            lambda res: (row_of(res), row),
            self.mem.put("owner", row),
            False,
        )

    def get(self):
        key = self.pick("account") if self.rnd.random() < 0.8 else None
        key = key or self.lane.ghost
        want = self.mem.account.get(key)
        columns = None if self.rnd.random() < 0.7 else ["id", "balance"]
        if columns and want:
            want = {c: want[c] for c in columns}

        async def call(r):
            return await r.get(Account, key, columns=columns)

        return Op("get", call, lambda res: (row_of(res), want), self.mem, False)

    def get_load(self):
        key = self.pick("account") or self.lane.ghost
        row = self.mem.account.get(key)
        load = self.rnd.choice(({"items": {}}, {"items": {"tags": {}}}, {"owner": {}}))
        want = None if row is None else nested(self.mem, "account", row, load)

        async def call(r):
            return await r.get(Account, key, load=load)

        return Op("get load", call, lambda res: (row_of(res), want), self.mem, False)

    def find(self):
        rnd, mem = self.rnd, self.mem
        conds = self.conds()
        order = rnd.choice((None, ["id"], ["-balance"], ["balance", "-id"]))
        limit = rnd.choice((None, 1, 3, 5))
        offset = rnd.choice((None, 0, 2))
        columns = rnd.choice((None, None, ["id", "email"]))
        rows = ordered([r for r in mem.rows("account") if matches(r, conds)], order)
        rows = window(rows, limit, offset)
        if columns:
            rows = [{c: r[c] for c in columns} for r in rows]

        async def call(r):
            return await r.find(
                Account,
                where=conds,
                order_by=order,
                limit=limit,
                offset=offset,
                columns=columns,
            )

        return Op(
            "find", call, lambda res: ([row_of(x) for x in res], rows), self.mem, False
        )

    def find_load(self):
        rnd, mem, lane = self.rnd, self.mem, self.lane
        depth = rnd.randint(1, 3)
        if rnd.random() < 0.7:
            model, table, load = Owner, "owner", LOADS[depth - 1]
            conds = {"id": lane.owner}
        else:
            model, table = Item, "item"
            load = [{"account": {}}, {"account": {"owner": {}}}, {"tags": {}}][
                depth - 1
            ]
            conds = {"account_id": self.pick("account") or lane.ghost}
        rows = [
            nested(mem, table, r, load) for r in mem.rows(table) if matches(r, conds)
        ]

        async def call(r):
            return await r.find(model, where=conds, load=load)

        return Op(
            f"find load{depth}",
            call,
            lambda res: ([row_of(x) for x in res], rows),
            mem,
            False,
        )

    def find_json(self):
        rnd, mem, lane = self.rnd, self.mem, self.lane
        if rnd.random() < 0.5:
            conds = self.conds()
            order = rnd.choice((["id"], ["-balance"]))
            limit = rnd.choice((None, 4))
            rows = window(
                ordered([r for r in mem.rows("account") if matches(r, conds)], order),
                limit,
                None,
            )

            async def call(r):
                return await r.find_json(
                    Account, where=conds, order_by=order, limit=limit
                )

        else:
            depth = rnd.randint(1, 3)
            load = LOADS[depth - 1]
            rows = [nested(mem, "owner", mem.owner[lane.owner], load)]

            async def call(r):
                return await r.find_json(Owner, where={"id": lane.owner}, load=load)

        return Op(
            "find_json",
            call,
            lambda res: (json.loads(res), rows),
            mem,
            False,
        )

    def count(self):
        conds = self.conds()
        want = sum(1 for r in self.mem.rows("account") if matches(r, conds))

        async def call(r):
            return await r.count(Account, conds)

        return Op("count", call, lambda res: (res, want), self.mem, False)

    def common(self):
        rnd, common = self.rnd, self.slot.common
        roll = rnd.random()
        if roll < 0.06:
            want = common.big.rows("account")
            as_json = rnd.random() < 0.5

            async def call(r):
                where = {"owner_id": BIG_OWNER}
                if as_json:
                    return json.loads(
                        await r.find_json(Account, where=where, order_by=["id"])
                    )
                return [
                    row_of(x)
                    for x in await r.find(Account, where=where, order_by=["id"])
                ]

            return Op("common big", call, lambda res: (res, want), self.mem, False)
        if roll < 0.38:
            key = rnd.choice(sorted(common.account))
            want = common.account[key]

            async def call(r):
                return await r.get(Account, key)

            return Op(
                "common get", call, lambda res: (row_of(res), want), self.mem, False
            )
        if roll < 0.7:
            owners = rnd.sample(sorted(common.owner), 2)
            depth = rnd.randint(1, 3)
            want = [
                nested(common, "owner", common.owner[o], LOADS[depth - 1])
                for o in sorted(owners)
            ]
            as_json = rnd.random() < 0.5

            async def call(r):
                if as_json:
                    return json.loads(
                        await r.find_json(
                            Owner, where={"id": ("in", owners)}, load=LOADS[depth - 1]
                        )
                    )
                return [
                    row_of(x)
                    for x in await r.find(
                        Owner, where={"id": ("in", owners)}, load=LOADS[depth - 1]
                    )
                ]

            return Op("common find", call, lambda res: (res, want), self.mem, False)
        owner = rnd.choice(sorted(common.owner))
        want = sum(1 for a in common.account.values() if a["owner_id"] == owner)

        async def call(r):
            return await r.count(Account, {"owner_id": owner})

        return Op("common count", call, lambda res: (res, want), self.mem, False)

    def cast(self, bad):
        n = self.rnd.randint(0, 10**6)
        token = f"{self.lane.marker}-bad-{n}"
        query = self.env.cast
        if not bad:

            async def call(r):
                return await r._send(query, {"s": str(n)})

            return Op("cast", call, lambda res: (res["rows"], [[n]]), self.mem, False)

        async def call(r):
            try:
                await r._send(query, {"s": token})
            except Exception as error:  # noqa: BLE001
                return error
            return None

        return Op(
            "cast bad",
            call,
            lambda res: (
                (type(res), token in str(res)),
                (OrmError, True),
            ),
            self.mem,
            True,
        )

    def insert_account(self):
        values, row = self.account_values()

        async def call(r):
            return await r.insert(Account, values)

        return Op(
            "insert",
            call,
            lambda res: (row_of(res), row),
            self.mem.put("account", row),
            False,
        )

    def insert_many(self):
        rnd = self.rnd
        n = rnd.randint(2, 10)
        shape = rnd.choice((True, False, None))
        pairs = [self.account_values(shape) for _ in range(n)]
        values = [v for v, _ in pairs]
        rows = [r for _, r in pairs]

        async def call(r):
            return await r.insert_many(Account, values)

        return Op(
            "insert_many",
            call,
            lambda res: (res, n),
            self.mem.put_many("account", rows),
            False,
        )

    def insert_item(self):
        account = self.pick("account")
        key = self.lane.new_id()
        row = {
            "id": key,
            "account_id": account,
            "sku": f"{self.lane.marker}-sku-{key}",
            "qty": self.rnd.choice((None, 1, 2, 3)),
            "marker": self.lane.marker,
        }

        async def call(r):
            return await r.insert(Item, dict(row))

        return Op(
            "insert item",
            call,
            lambda res: (row_of(res), row),
            self.mem.put("item", row),
            False,
        )

    def insert_tags(self):
        item = self.pick("item")
        rows = []
        for _ in range(self.rnd.randint(1, 4)):
            key = self.lane.new_id()
            rows.append(
                {
                    "id": key,
                    "item_id": item,
                    "name": self.rnd.choice(LABELS),
                    "marker": self.lane.marker,
                }
            )

        async def call(r):
            return await r.insert_many(Tag, [dict(row) for row in rows])

        return Op(
            "insert tags",
            call,
            lambda res: (res, len(rows)),
            self.mem.put_many("tag", rows),
            False,
        )

    def update(self):
        rnd = self.rnd
        key = self.pick("account") if rnd.random() < 0.85 else None
        key = key or self.lane.ghost
        changes = {}
        if rnd.random() < 0.8:
            changes["balance"] = rnd.randint(0, 999)
        if not changes or rnd.random() < 0.5:
            changes["label"] = rnd.choice(LABELS + (None,))
        old = self.mem.account.get(key)
        if old is None:
            want, after = None, self.mem
        else:
            want = {**old, **changes}
            after = self.mem.put("account", want)

        async def call(r):
            return await r.update(Account, key, changes)

        return Op("update", call, lambda res: (row_of(res), want), after, False)

    def update_where(self):
        conds = self.conds()
        label = f"w{self.lane.used}é"
        hits = [r for r in self.mem.rows("account") if matches(r, conds)]
        after = self.mem.put_many("account", [{**r, "label": label} for r in hits])

        async def call(r):
            return await r.update_where(Account, conds, {"label": label})

        return Op(
            "update_where",
            call,
            lambda res: (res, len(hits)),
            after if hits else self.mem,
            False,
        )

    def delete(self):
        rnd, mem = self.rnd, self.mem
        table = rnd.choice(
            ("tag", "tag", "item", "item", "account", "account", "owner")
        )
        model = MODELS[table]
        key = self.pick(table) if rnd.random() < 0.9 else None
        key = key or self.lane.ghost
        present = key in getattr(mem, table)
        child = {
            "owner": ("account", "owner_id"),
            "account": ("item", "account_id"),
            "item": ("tag", "item_id"),
        }.get(table)
        referenced = (
            present and child and any(r[child[1]] == key for r in mem.rows(child[0]))
        )

        async def call(r):
            return await r.delete(model, key)

        if referenced:
            return Op(
                f"delete {table} referenced",
                failing(call),
                lambda res: (type(res), IntegrityError),
                mem,
                True,
            )
        after = mem.drop(table, key) if present else mem
        return Op(f"delete {table}", call, lambda res: (res, present), after, False)

    def error(self):
        rnd, lane, mem = self.rnd, self.lane, self.mem
        kind = rnd.choice(("unique", "fk", "notnull", "check", "fk2"))
        if kind == "unique" and not mem.account:
            kind = "check"
        key = lane.new_id()
        if kind == "unique":
            email = mem.account[self.pick("account")]["email"]
            model = Account
            values = {"id": key, "owner_id": lane.owner, "email": email}
        elif kind == "fk":
            model = Item
            values = {"id": key, "account_id": lane.ghost, "sku": "x"}
        elif kind == "fk2":
            model = Account
            values = {
                "id": key,
                "owner_id": lane.ghost,
                "email": f"{lane.marker}-fk-{key}",
            }
        elif kind == "notnull":
            model = Account
            values = {"id": key, "owner_id": lane.owner}
        else:
            model = Account
            values = {
                "id": key,
                "owner_id": lane.owner,
                "email": f"{lane.marker}-neg-{key}",
                "balance": -1 - rnd.randint(0, 5),
            }
        values["marker"] = lane.marker

        async def make(r):
            return await r.insert(model, values)

        return Op(
            f"error {kind}",
            failing(make),
            lambda res: (type(res), IntegrityError),
            mem,
            True,
        )

    def draw(self):
        rnd, mem = self.rnd, self.mem
        if not mem.owner:
            return self.owner_insert()
        weights = [
            (self.get, 10),
            (self.get_load, 4),
            (self.find, 8),
            (self.find_load, 8),
            (self.find_json, 8),
            (self.count, 5),
            (self.common, 8),
            (lambda: self.cast(False), 3),
            (lambda: self.cast(True), 3),
            (self.insert_account, 8),
            (self.insert_many, 5),
            (self.update, 6),
            (self.update_where, 4),
            (self.delete, 4),
            (self.error, 6),
        ]
        if mem.account:
            weights += [(self.insert_item, 5)]
        if mem.item:
            weights += [(self.insert_tags, 4)]
        total = sum(w for _, w in weights)
        roll = rnd.uniform(0, total)
        for make, weight in weights:
            roll -= weight
            if roll <= 0:
                return make()
        return weights[-1][0]()


class Rollback(Exception):
    pass


class Env:
    def __init__(self, orm, raw, common, ctx, gate, pool_size):
        self.orm, self.raw, self.common, self.ctx = orm, raw, common, ctx
        self.gate, self.pool_size = gate, pool_size
        self.cast = None


async def run_op(env, lane, op, runner):
    """One call: its answer is the model's, and the model moves on."""
    if op.after is not lane.mem:
        lane.pending = (lane.mem, op.after)
    result = await op.call(runner)
    got, want = op.verify(result)
    assert got == want, (
        f"{env.ctx} lane {lane.base} {op.label}: got {got!r}, want {want!r}\n"
        f"lane history: {lane.history()}"
    )
    if op.after is not lane.mem:
        lane.mem = op.after
        lane.pending = None


READ_OPS = {"get", "find", "find_json", "count", "common", "cast"}


async def run_tx(env, slot, lane, rnd):
    """A transaction: reads see its own writes, nobody else does; it commits or rolls
    back (or aborts on an error, which ends in a rollback too)."""
    orm = env.orm
    before = lane.mem
    intent = rnd.choice(("commit", "commit", "rollback", "abort"))
    async with env.gate, orm.transaction() as tx:
        lane.pending = (before, None)
        mem = before
        aborted = False
        opened = False  # a transaction block opens at the first statement that is not a read
        for _ in range(rnd.randint(2, 6)):
            gen = Gen(slot, lane, mem, rnd, True, env)
            op = gen.draw()
            if op.aborts and intent != "abort":
                continue
            result = await op.call(tx)
            got, want = op.verify(result)
            assert got == want, (
                f"{env.ctx} lane {lane.base} tx {op.label}: got {got!r}, want {want!r}\n"
                f"lane history: {lane.history()}"
            )
            mem = op.after
            opened = opened or op.label.split()[0] not in READ_OPS
            if op.aborts and not opened:
                # a read that fails before the first write ran outside any block (no
                # BEGIN was sent): nothing is aborted, the block goes on
                assert await tx.count(Owner) is not None
                continue
            if op.aborts:
                aborted = True
                with pytest.raises(OrmError) as info:
                    await tx.count(Owner)
                assert not isinstance(info.value, IntegrityError)
                break
            if env.pool_size >= 3 and rnd.random() < 0.15 and mem is not before:
                seen = await orm.find(
                    Account, where={"owner_id": lane.owner}, order_by=["id"]
                )
                assert [row_of(x) for x in seen] == [
                    r for r in before.rows("account") if r["owner_id"] == lane.owner
                ], (
                    f"{env.ctx} lane {lane.base} a transaction's writes are visible outside"
                )
        if intent == "rollback" and not aborted:
            raise Rollback
        if aborted:
            mem = before  # COMMIT of an aborted transaction is a rollback
        else:
            lane.pending = (before, mem)
    # a rollback never gets here: ``Rollback`` leaves through the caller
    lane.mem = mem
    lane.pending = None


async def guarded(coro, mode):
    """``coro`` with the cancellation of ``mode`` (None: none) aimed at it alone:
    ``(True, its value)``, or ``(False, None)`` when the cancel got it."""
    if mode is None:
        return True, await coro
    kind, arg = mode
    if kind == "ctx":
        try:
            async with asyncio.timeout(arg):
                return True, await coro
        except TimeoutError:
            return False, None
    if kind == "timeout":
        try:
            return True, await asyncio.wait_for(coro, arg)
        except asyncio.TimeoutError:
            return False, None
    child = asyncio.ensure_future(coro)
    try:
        if kind == "turns":
            for _ in range(arg):
                await asyncio.sleep(0)
        else:
            await asyncio.sleep(arg)
    except BaseException:
        child.cancel()
        raise
    child.cancel()
    try:
        return True, await child
    except asyncio.CancelledError:
        if getattr(asyncio.current_task(), "cancelling", lambda: 0)():
            raise
        return False, None


class Chaos:
    def __init__(self, p=0.0, tasks=0.0):
        self.p, self.tasks = p, tasks

    def pick(self, rnd):
        if rnd.random() >= self.p:
            return None
        roll = rnd.random()
        if roll < 0.25:
            return ("timeout", rnd.choice((0, 0.0003, 0.001, 0.002, 0.005)))
        if roll < 0.4 and hasattr(asyncio, "timeout"):
            return ("ctx", rnd.choice((0, 0.0003, 0.001, 0.002, 0.005)))
        if roll < 0.8:
            return ("turns", rnd.randint(0, 12))
        return ("sleep", rnd.random() * 0.004)


async def slot_main(env, slot, ops, chaos):
    rnd = slot.rnd
    for _ in range(ops):
        lane = slot.current()
        mode = chaos.pick(rnd)
        if lane.mem.owner and rnd.random() < 0.18:
            work = run_tx(env, slot, lane, rnd)
            what = "tx"
        else:
            op = Gen(slot, lane, lane.mem, rnd, False, env).draw()
            work = run_op(env, lane, op, env.orm)
            what = op.label
        lane.trail.append(f"{what} cancel={mode}")
        try:
            done, _ = await guarded(work, mode)
            lane.trail[-1] += " -> done" if done else " -> cut"
        except Rollback:
            lane.pending = None
            lane.trail[-1] += " -> rolled back"
        if rnd.random() < 0.3:
            await asyncio.sleep(0)


async def run_round(env, ops, chaos, nslots, label, disturb=None):
    """One round: ``nslots`` tasks on distinct lanes, then every check."""
    ctx = env.ctx
    seed = f"{SEED}/{label}"
    slots = [Slot(i, f"{seed}/{i}", env.common) for i in range(nslots)]
    tasks = [asyncio.ensure_future(slot_main(env, slot, ops, chaos)) for slot in slots]
    killer = random.Random(f"{seed}/kill")

    async def kill(task):
        await asyncio.sleep(killer.random() * 0.05)
        task.cancel()

    killers = [
        asyncio.ensure_future(kill(task))
        for task in tasks
        if killer.random() < chaos.tasks
    ]
    extra = [asyncio.ensure_future(disturb())] if disturb else []
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for task in killers + extra:
        task.cancel()
    await asyncio.gather(*killers, *extra, return_exceptions=True)
    await asyncio.sleep(0.02)  # the calls that were cut finish unwinding
    for result in results:
        if isinstance(result, BaseException) and not isinstance(
            result, asyncio.CancelledError
        ):
            raise result
    await wait_idle(env.raw, ctx)
    check_state(env, slots)
    return slots


def check_state(env, slots):
    """The tables are what the model says; a lane whose write was cut off holds its
    state from before or after the write, whole."""
    expected = Mem()
    for slot in slots:
        for lane in slot.lanes:
            if lane.pending is not None:
                before, after = lane.pending
                seen = load_mem(env.raw, lane.base, lane.base + LANE - 1)
                assert seen == before or (after is not None and seen == after), (
                    f"{env.ctx} lane {lane.base}: a cancelled write left a partial state "
                    f"(lane history: {lane.history()}): "
                    f"{seen.count()} rows, before {before.count()}, "
                    f"after {None if after is None else after.count()}"
                )
                lane.mem = seen
                lane.pending = None
            for name in TABLES:
                getattr(expected, name).update(getattr(lane.mem, name))
    seen = load_mem(env.raw, FIRST, 2**31 - 1)
    for name in TABLES:
        assert getattr(seen, name) == getattr(expected, name), (
            f"{env.ctx}: {name} differs from the model: "
            f"{len(getattr(seen, name))} rows, model {len(getattr(expected, name))}"
        )


async def probe_after(env, label):
    """The orm answers exactly: 64 gets of distinct keys, finds, counts, find_json."""
    orm, common, ctx = env.orm, env.common, env.ctx
    keys = sorted(common.account)[:64]
    got = await asyncio.gather(*[orm.get(Account, key) for key in keys])
    assert [row_of(x) for x in got] == [common.account[k] for k in keys], (
        f"{ctx} {label}: 64 gets"
    )
    big = await asyncio.gather(
        orm.find_json(Account, where={"owner_id": BIG_OWNER}, order_by=["id"]),
        orm.count(Account, {"owner_id": BIG_OWNER}),
        orm.get(Account, BIG_OWNER + BIG_ROWS),
    )
    assert json.loads(big[0]) == common.big.rows("account"), f"{ctx} {label}: big"
    assert big[1] == BIG_ROWS and big[2].id == BIG_OWNER + BIG_ROWS, f"{ctx} {label}"
    owners = sorted(common.owner)

    async def one(o):
        found = await orm.find(Owner, where={"id": o}, load=LOADS[2])
        body = json.loads(
            await orm.find_json(Owner, where={"id": o}, load=LOADS[o % 3])
        )
        n = await orm.count(Account, {"owner_id": o})
        return [row_of(x) for x in found], body, n

    outcomes = await asyncio.gather(*[one(o) for o in owners])
    for o, (found, body, n) in zip(owners, outcomes):
        assert found == [nested(common, "owner", common.owner[o], LOADS[2])], (
            f"{ctx} {label}"
        )
        assert body == [nested(common, "owner", common.owner[o], LOADS[o % 3])], (
            f"{ctx} {label}"
        )
        assert n == COMMON_PER_OWNER, f"{ctx} {label}"


def make_env(orm, raw, common, ctx, pool_size):
    env = Env(
        orm, raw, common, ctx, asyncio.Semaphore(max(1, pool_size - 1)), pool_size
    )
    env.cast = prepare(orm._db, select(cast(bindparam("s", type_=String), Integer)))
    return env


# -- 1. the mixed workload -------------------------------------------------------------------


@pytest.mark.parametrize("pool_size", [4, 8])
def test_mixed_workload_matches_the_model(run, raw, dsn, flights, pool_size):
    test = ctx_of("mixed", f"pool={pool_size}")

    async def scenario(orm):
        sizes = 0
        for n in range(rounds(2)):
            common = reset(raw)
            env = make_env(orm, raw, common, f"{test} round={n}", pool_size)
            with Peak(dsn) as peak:
                slots = await run_round(
                    env, 40, Chaos(), 12 + 4 * (n % 3), f"mixed/{pool_size}/{n}"
                )
            assert peak.peak <= pool_size + 2, f"{env.ctx} {peak.peak} backends"
            sizes += sum(len(lane.mem.account) for s in slots for lane in s.lanes)
            await probe_after(env, "after")
        assert sizes > 50, "the workload wrote nothing"

    run(scenario, pool_size)
    assert flights.shared() > 0, f"{test}: no flight carried two statements"
    assert flights.statements > len(flights.sizes), f"{test}: nothing coalesced"


# -- 2. random cancellations -----------------------------------------------------------------


async def sleeper(pool, seconds):
    """A raw ``pg_sleep`` on a connection of the Orm's own pool: the connection is busy."""
    async with pool.acquire() as conn:
        cur = conn.cursor()
        await cur.execute("SELECT pg_sleep(%s)", (seconds,))
        await cur.fetchall()


async def held(pool, seconds, cut):
    """``sleeper`` that a timeout of ``cut`` seconds (None: no timeout) may interrupt."""
    if cut is None:
        await sleeper(pool, seconds)
    else:
        await guarded(sleeper(pool, seconds), ("timeout", cut))


def disturber(orm, pool_size, seed):
    """Connections held busy by slow statements, again and again, some of them cut."""
    rnd = random.Random(seed)

    async def go():
        while True:
            await asyncio.gather(
                *[
                    held(
                        orm._pool,
                        rnd.uniform(0.002, 0.02),
                        rnd.choice((None, None, 0.0005, 0.003)),
                    )
                    for _ in range(rnd.randint(1, pool_size - 1))
                ]
            )

    return go


@pytest.mark.parametrize("pool_size", [4, 8])
def test_random_cancellations(run, raw, dsn, flights, pool_size):
    test = ctx_of("cancel", f"pool={pool_size}")

    async def scenario(orm):
        for n in range(rounds(3)):
            common = reset(raw)
            env = make_env(orm, raw, common, f"{test} round={n}", pool_size)
            chaos = Chaos(p=0.4, tasks=0.25)
            with Peak(dsn) as peak:
                await run_round(
                    env,
                    60,
                    chaos,
                    14 + 2 * (n % 4),
                    f"cancel/{pool_size}/{n}",
                    disturber(orm, pool_size, f"{SEED}/{n}") if n % 2 else None,
                )
            assert peak.peak <= pool_size + 2, f"{env.ctx} {peak.peak} backends"
            await probe_after(env, "after the round")

    run(scenario, pool_size)
    assert flights.shared() > 0, f"{test}: no flight carried two statements"


# -- cancel at chosen points -----------------------------------------------------------------


def sleep_query(orm):
    return prepare(
        orm._db, select(func.pg_sleep(bindparam("t", type_=sa.Float)).label("slept"))
    )


DELAYS = [("turns", n) for n in range(6)] + [
    ("timeout", t) for t in (0, 0.0004, 0.002, 0.012)
]


async def delay(mode):
    kind, arg = mode
    if kind == "turns":
        for _ in range(arg):
            await asyncio.sleep(0)
    else:
        await asyncio.sleep(arg)


def test_cancel_first_middle_last_of_a_flight(run, raw, flights):
    """Behind a slow statement the next callers share one flight: whichever of its
    statements is cut (or all), the others get their own rows."""
    test = ctx_of("flight-position")
    width = 9

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 4)
        slow = sleep_query(orm)
        keys = sorted(common.account)
        rnd = random.Random(f"{SEED}/positions")
        cases = 0
        for sweep in range(rounds(2)):
            for victims in (
                [0],
                [width // 2],
                [width - 1],
                [0, width - 1],
                list(range(width)),
            ):
                for mode in DELAYS:
                    first = rnd.randint(0, len(keys) - width)
                    picked = keys[first : first + width]

                    async def hold():
                        return await orm._send(slow, {"t": 0.008})

                    holder = asyncio.ensure_future(hold())
                    await asyncio.sleep(0)
                    tasks = [asyncio.ensure_future(orm.get(Account, k)) for k in picked]
                    await delay(mode)
                    for v in victims:
                        tasks[v].cancel()
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for i, (key, res) in enumerate(zip(picked, results)):
                        if isinstance(res, asyncio.CancelledError):
                            assert i in victims, (
                                f"{test} {mode} {victims}: task {i} cancelled"
                            )
                            continue
                        assert not isinstance(res, BaseException), f"{test} {res!r}"
                        assert row_of(res) == common.account[key], (
                            f"{test} {mode} victims {victims}: task {i} got {row_of(res)}"
                        )
                    assert (await holder)["rows"] is not None
                    cases += 1
                await probe_after(env, f"after {victims}")
        await wait_idle(raw, test)
        return cases

    assert run(scenario, 4) > 20
    assert flights.biggest >= 4, (
        f"{test}: the callers behind the slow statement never shared a flight"
    )


def test_cancel_while_another_task_is_mid_flight_on_the_connection(run, raw):
    """Several tasks share ONE transaction (one connection): the statement of one is on
    the wire while the others wait for the connection, and some of them are cut."""
    test = ctx_of("shared-connection")

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 4)
        slow = sleep_query(orm)
        keys = sorted(common.account)
        rnd = random.Random(f"{SEED}/shared")
        for n in range(rounds(8)):
            async with orm.transaction() as tx:

                async def reader(i, key):
                    if i % 3 == 0:
                        await tx._send(slow, {"t": 0.002})
                    row = await tx.get(Account, key)
                    assert row_of(row) == common.account[key], f"{test} reader {i}"
                    body = json.loads(await tx.find_json(Account, where={"id": key}))
                    assert body == [common.account[key]], f"{test} json {i}"
                    number = i * 100 + n
                    res = await tx._send(env.cast, {"s": str(number)})
                    assert res["rows"] == [[number]], f"{test} cast {i}"
                    return True

                async def failing_reader(i):
                    token = f"tok-{i}-{n}"
                    try:
                        await tx._send(env.cast, {"s": token})
                    except OrmError as error:
                        return token in str(error)
                    return False

                tasks = [
                    asyncio.ensure_future(reader(i, keys[(n * 7 + i) % len(keys)]))
                    for i in range(10)
                ]
                victims = set(rnd.sample(range(10), 4))

                async def killer(i, task):
                    await delay(rnd.choice(DELAYS))
                    if i in victims:
                        task.cancel()

                await asyncio.gather(*[killer(i, t) for i, t in enumerate(tasks)])
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for i, res in enumerate(results):
                    if isinstance(res, asyncio.CancelledError):
                        assert i in victims
                    else:
                        assert res is True, f"{test} task {i}: {res!r}"
                # the connection serves the next statement with its own answer; a
                # failing statement (which aborts the transaction) comes last
                assert await tx.count(Account, {"owner_id": 1}) == COMMON_PER_OWNER
                assert await failing_reader(99) is True
        await wait_idle(raw, test)
        await probe_after(env, "after")

    run(scenario, 4)


@pytest.mark.parametrize("intent", ["commit", "rollback"])
def test_cancel_a_transaction_at_every_phase(run, raw, intent):
    """A transaction is cut after 0..n loop turns / ms: in its body, in its COMMIT or
    ROLLBACK, after it. Nothing stays open, and it either happened or it did not."""
    test = ctx_of("tx-phase", intent)

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 3)
        outcomes = set()
        modes = [("turns", n) for n in range(48)] + [
            ("sleep", s) for s in (0.0003, 0.0006, 0.001, 0.0015, 0.002, 0.003, 0.005)
        ]
        modes.append(("complete", None))
        for sweep in range(rounds(1)):
            for index, mode in enumerate(modes):
                base = FIRST + (sweep * 100 + index) * LANE
                owner = {"id": base, "name": "tx-owner", "marker": "tx"}
                accounts = [
                    {
                        "id": base + 1 + j,
                        "owner_id": base,
                        "email": f"tx-{base}-{j}",
                        "balance": j,
                        "label": "dflt",
                        "marker": "tx",
                    }
                    for j in range(3)
                ]
                before = Mem()
                after = before.put("owner", owner).put_many("account", accounts)
                after_all = after.put("account", {**accounts[1], "balance": 77})

                async def body():
                    async with orm.transaction() as tx:
                        await tx.insert(Owner, dict(owner))
                        await tx.insert_many(Account, [dict(a) for a in accounts])
                        seen = await tx.get(Account, base + 2)
                        assert row_of(seen) == accounts[1]
                        await tx.update(Account, base + 2, {"balance": 77})
                        assert await tx.count(Account, {"owner_id": base}) == 3
                        if intent == "rollback":
                            raise Rollback

                task = asyncio.ensure_future(body())
                if mode[0] == "complete":
                    await asyncio.wait([task])
                else:
                    await delay(mode)
                    task.cancel()
                try:
                    await task
                    outcomes.add("done")
                except Rollback:
                    outcomes.add("rolled back")
                except asyncio.CancelledError:
                    outcomes.add("cut")
                await wait_idle(raw, f"{test} {mode}")
                seen = load_mem(raw, base, base + LANE - 1)
                allowed = [before] + ([after_all] if intent == "commit" else [])
                assert seen in allowed, (
                    f"{test} {mode}: partial state, {seen.count()} rows"
                )
                # the connection the transaction used is whole again
                async with orm.transaction() as tx:
                    assert await tx.count(Owner, {"id": base}) == (
                        1 if seen.owner else 0
                    )
                assert await orm.count(Account, {"owner_id": base}) == len(seen.account)
        assert "cut" in outcomes, f"{test}: the sweep never cut a transaction"
        assert "done" in outcomes or "rolled back" in outcomes, f"{test}: {outcomes}"
        await probe_after(env, "after")

    run(scenario, 3)


def test_cancel_during_the_commit(run, raw):
    """A tag with a deferred slow trigger makes COMMIT last ~40 ms: the transaction is cut
    while the server is committing it. Whether it committed is the server's to say, but
    it is all of it or none, the connection is dropped or whole, and the pool recovers."""
    test = ctx_of("commit-window")

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 2)
        outcomes = {"cut": 0, "done": 0}
        waits = [0.001, 0.005, 0.01, 0.02, 0.03, None] * rounds(2)
        for index, wait in enumerate(waits):
            base = FIRST + index * LANE
            rows = {
                "owner": {"id": base, "name": "c", "marker": "c"},
                "account": {
                    "id": base + 1,
                    "owner_id": base,
                    "email": f"c-{base}",
                    "balance": 5,
                    "label": "dflt",
                    "marker": "c",
                },
                "item": {
                    "id": base + 2,
                    "account_id": base + 1,
                    "sku": "c",
                    "qty": 1,
                    "marker": "c",
                },
                "tag": {
                    "id": base + 3,
                    "item_id": base + 2,
                    "name": "slow-commit",
                    "marker": "c",
                },
            }
            before = Mem()
            after = Mem()
            for name, row in rows.items():
                after = after.put(name, row)
            written = asyncio.Event()

            async def body():
                async with orm.transaction() as tx:
                    for model, name in (
                        (Owner, "owner"),
                        (Account, "account"),
                        (Item, "item"),
                        (Tag, "tag"),
                    ):
                        await tx.insert(model, dict(rows[name]))
                    written.set()

            task = asyncio.ensure_future(body())
            await written.wait()
            if wait is None:
                await asyncio.wait([task])
            else:
                await asyncio.sleep(wait)
                task.cancel()
            try:
                await task
                outcomes["done"] += 1
            except asyncio.CancelledError:
                outcomes["cut"] += 1
            await wait_idle(raw, f"{test} wait={wait}")
            seen = load_mem(raw, base, base + LANE - 1)
            assert seen in (before, after), (
                f"{test} wait={wait}: {seen.count()} of 4 rows"
            )
            if wait is None:
                assert seen == after, (
                    f"{test}: a transaction that returned is not durable"
                )
            # the pool recovers: both slots serve, whatever happened to the connection
            got = await asyncio.gather(
                *[orm.get(Account, k) for k in sorted(common.account)[:8]]
            )
            assert [row_of(x) for x in got] == [
                common.account[k] for k in sorted(common.account)[:8]
            ]
        assert outcomes["cut"] and outcomes["done"], f"{test}: {outcomes}"
        await probe_after(env, "after")

    run(scenario, 2)


def _kinds(orm, env, slow):
    """Calls to cut: ``(name, make(i, ids) -> coroutine, expected rows of the call)``."""

    def account(key, label):
        return {
            "id": key,
            "owner_id": None,
            "email": f"k-{key}",
            "balance": 1,
            "label": label,
            "marker": "k",
        }

    async def tx_insert(ids):
        async with orm.transaction() as tx:
            for key in ids:
                await tx.insert(Account, account(key, "tx"))
            await tx.find(Account, where={"id": ("in", ids)})

    async def mixed_shapes(ids):
        rows = [account(key, "m") for key in ids]
        for row in rows[::2]:
            del row["label"]
        return await orm.insert_many(Account, rows)

    return [
        (
            "insert",
            lambda i, ids: orm.insert(Account, account(ids[0], "one")),
            1,
        ),
        (
            "insert_many",
            lambda i, ids: orm.insert_many(Account, [account(k, "many") for k in ids]),
            4,
        ),
        ("insert_many mixed", lambda i, ids: mixed_shapes(ids), 4),
        ("transaction", lambda i, ids: tx_insert(ids), 4),
        ("get", lambda i, ids: orm.get(Account, 1001), 0),
        ("find_json", lambda i, ids: orm.find_json(Owner, load=LOADS[2]), 0),
        ("find graph", lambda i, ids: orm.find(Owner, load=LOADS[2]), 0),
        ("find_json plain", lambda i, ids: orm.find_json(Account, order_by=["-id"]), 0),
        ("cast bad", lambda i, ids: orm._send(env.cast, {"s": f"b{i}"}), 0),
        ("slow", lambda i, ids: orm._send(slow, {"t": 0.003}), 0),
        (
            "update_where",
            lambda i, ids: orm.update_where(
                Account, {"id": ("in", ids)}, {"label": "uw"}
            ),
            0,
        ),
    ]


def test_cancelled_calls_leave_their_connection_clean(run, raw):
    """ONE connection serves everything, so every call after a cut one runs on the
    connection that still has the cut statement's reply to drain."""
    test = ctx_of("single-connection")

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 1)
        slow = sleep_query(orm)
        keys = sorted(common.account)
        rnd = random.Random(f"{SEED}/single")
        kinds = _kinds(orm, env, slow)
        modes = [("turns", n) for n in range(14)] + [
            ("sleep", s) for s in (0.0002, 0.0005, 0.001, 0.002, 0.004)
        ]
        for sweep in range(rounds(1)):
            for number, (name, make, width) in enumerate(kinds):
                returned = {}
                for index, mode in enumerate(modes):
                    ids = [
                        FIRST + ((sweep * 20 + number) * 100 + index) * 8 + j
                        for j in range(4)
                    ]
                    task = asyncio.ensure_future(make(index, ids))
                    await delay(mode)
                    task.cancel()
                    try:
                        await task
                        returned[index] = ids
                    except asyncio.CancelledError:
                        pass
                    except OrmError as error:
                        assert name == "cast bad", f"{test} {name}: {error}"
                        assert f"b{index}" in str(error), f"{test} {error}"
                    # the next calls get their own rows
                    key = keys[rnd.randrange(len(keys))]
                    got = await orm.get(Account, key)
                    assert row_of(got) == common.account[key], f"{test} {name} {mode}"
                    if index % 5 == 0:
                        o = 1 + index % COMMON_OWNERS
                        body = json.loads(
                            await orm.find_json(Owner, where={"id": o}, load=LOADS[1])
                        )
                        assert body == [
                            nested(common, "owner", common.owner[o], LOADS[1])
                        ]
                        count = await orm.count(Account, {"owner_id": o})
                        assert count == COMMON_PER_OWNER
                await wait_idle(raw, f"{test} {name}")
                if width:
                    low = FIRST + ((sweep * 20 + number) * 100) * 8
                    seen = load_mem(raw, low, low + 100 * 8)
                    for index in range(len(modes)):
                        ids = [low + index * 8 + j for j in range(4)]
                        present = [k for k in ids if k in seen.account]
                        want = width if width == 4 else 1
                        assert len(present) in (0, want), (
                            f"{test} {name} {modes[index]}: partial write {present}"
                        )
                        if index in returned:
                            assert len(present) == want, (
                                f"{test} {name}: returned but missing"
                            )
                    raw.cursor().execute(
                        "DELETE FROM ost_account WHERE id >= %s", (FIRST,)
                    )
        await probe_after(env, "after")

    run(scenario, 1)


# -- 3. ordering -----------------------------------------------------------------------------


def test_one_tasks_calls_are_strictly_ordered(run, raw, flights):
    """Calls of ONE task see each other in order, across ``sleep(0)`` and while other
    tasks keep every connection and every flight busy."""
    test = ctx_of("ordered")

    async def scenario(orm):
        common = reset(raw)
        keys = sorted(common.account)
        stop = asyncio.Event()

        async def hammer(i):
            rnd = random.Random(f"{SEED}/hammer/{i}")
            base = FIRST + (500 + i) * LANE
            n = 0
            while not stop.is_set():
                key = rnd.choice(keys)
                got = await asyncio.gather(
                    orm.get(Account, key),
                    orm.count(Account, {"owner_id": key // 1000}),
                    orm.find_json(Account, where={"id": key}),
                )
                assert row_of(got[0]) == common.account[key], f"{test} hammer {i}"
                assert got[1] == COMMON_PER_OWNER
                assert json.loads(got[2]) == [common.account[key]]
                if i % 2:
                    n += 1
                    row = {
                        "id": base + n % 100,
                        "owner_id": None,
                        "email": f"h-{i}-{n}",
                        "balance": 1,
                        "marker": f"h{i}",
                    }
                    await orm.insert(Account, row)
                    assert await orm.delete(Account, row["id"]) is True
                await asyncio.sleep(0)

        async def writer(i):
            rnd = random.Random(f"{SEED}/writer/{i}")
            base = FIRST + i * LANE
            marker = f"w{i}"
            owner = {"id": base, "name": marker, "marker": marker}
            await orm.insert(Owner, dict(owner))
            where = {"owner_id": base}
            live = {}
            for round_ in range(rounds(12)):
                key = base + 1 + round_ % 100
                if key in live:
                    assert await orm.delete(Account, key) is True
                    del live[key]
                row = {
                    "id": key,
                    "owner_id": base,
                    "email": f"{marker}-{round_}",
                    "balance": 0,
                    "label": "dflt",
                    "marker": marker,
                }
                made = await orm.insert(Account, dict(row))
                live[key] = row
                if rnd.random() < 0.5:
                    await asyncio.sleep(0)
                assert row_of(await orm.get(Account, key)) == row
                assert await orm.count(Account, where) == len(live), f"{test} count"
                for v in range(1, 5):
                    row = {**row, "balance": v}
                    live[key] = row
                    assert (await orm.update(Account, key, {"balance": v})).balance == v
                    if rnd.random() < 0.5:
                        await asyncio.sleep(0)
                    assert (await orm.get(Account, key)).balance == v, (
                        f"{test} writer {i}: a read overtook the write {v}"
                    )
                    assert await orm.count(Account, {**where, "balance": v}) == sum(
                        1 for r in live.values() if r["balance"] == v
                    )
                moved = await orm.update_where(Account, where, {"label": f"r{round_}"})
                assert moved == len(live)
                live = {k: {**r, "label": f"r{round_}"} for k, r in live.items()}
                found = await orm.find(Account, where=where, order_by=["id"])
                assert [row_of(x) for x in found] == [live[k] for k in sorted(live)]
                if round_ % 2:
                    assert await orm.delete(Account, key) is True
                    del live[key]
                    assert await orm.get(Account, key) is None
                    again = await orm.insert(
                        Account, {**row, "balance": 9, "label": "back"}
                    )
                    live[key] = {**row, "balance": 9, "label": "back"}
                    assert row_of(again) == live[key]
                    assert made.id == key
            assert [
                row_of(x) for x in await orm.find(Account, where=where, order_by=["id"])
            ] == [live[k] for k in sorted(live)]
            return owner, live

        hammers = [asyncio.ensure_future(hammer(i)) for i in range(8)]
        results = await asyncio.gather(*[writer(i) for i in range(6)])
        stop.set()
        await asyncio.gather(*hammers)
        await wait_idle(raw, test)
        expected = Mem()
        for owner, live in results:
            expected = expected.put("owner", owner).put_many("account", live.values())
        mine = load_mem(raw, FIRST, FIRST + 6 * LANE - 1)
        assert mine == expected, f"{test}: the tables are not what the writers saw"

    run(scenario, 2)
    assert flights.shared() > 0, f"{test}: nothing coalesced"


def test_the_statements_of_one_transaction_are_serialised(run, raw):
    """Tasks that share a transaction run their statements one after the other, in the
    order they asked: the model of that order is exactly what they see."""
    test = ctx_of("tx-serial")

    async def scenario(orm):
        reset(raw)
        for sweep in range(rounds(6)):
            base = FIRST + sweep * LANE
            await orm.insert(Owner, {"id": base, "name": "s", "marker": "s"})
            where = {"owner_id": base}
            calls, wants = [], []  # a call and (how to read its answer, what it is)
            live = {}
            async with orm.transaction() as tx:
                for i in range(14):
                    key = base + 1 + i
                    row = {
                        "id": key,
                        "owner_id": base,
                        "email": f"s-{base}-{i}",
                        "balance": i,
                        "label": "dflt",
                        "marker": "s",
                    }
                    live[key] = row
                    calls.append(tx.insert(Account, dict(row)))
                    wants.append((row_of, row))
                    calls.append(tx.count(Account, where))
                    wants.append((int, len(live)))
                    if i % 3 == 2:
                        label = f"u{i}"
                        live = {k: {**r, "label": label} for k, r in live.items()}
                        calls.append(tx.update_where(Account, where, {"label": label}))
                        wants.append((int, len(live)))
                    if i % 4 == 3:
                        victim = key - 1
                        del live[victim]
                        calls.append(tx.delete(Account, victim))
                        wants.append((bool, True))
                        calls.append(tx.count(Account, where))
                        wants.append((int, len(live)))
                calls.append(tx.find(Account, where=where, order_by=["id"]))
                final = [live[k] for k in sorted(live)]
                wants.append((lambda found: [row_of(x) for x in found], final))
                results = await asyncio.gather(*calls)
                for number, (res, (read, want)) in enumerate(zip(results, wants)):
                    assert read(res) == want, (
                        f"{test} sweep {sweep}: statement {number} out of order: {res!r}"
                    )
                assert await orm.count(Account, where) == 0  # not visible before commit
            found = await orm.find(Account, where=where, order_by=["id"])
            assert [row_of(x) for x in found] == final
        await wait_idle(raw, test)

    run(scenario, 4)


def test_forty_transactions_on_a_pool_of_eight(run, raw):
    test = ctx_of("40tx")

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 8)

        async def work(i):
            base = FIRST + i * LANE
            marker = f"t{i}"
            owner = {"id": base, "name": marker, "marker": marker}
            rows = [
                {
                    "id": base + 1 + j,
                    "owner_id": base,
                    "email": f"{marker}-{j}",
                    "balance": j,
                    "label": "dflt",
                    "marker": marker,
                }
                for j in range(4)
            ]
            fate = ("commit", "rollback", "integrity", "commit", "error")[i % 5]
            async with orm.transaction() as tx:
                await tx.insert(Owner, dict(owner))
                await asyncio.sleep(0)
                assert await tx.insert_many(Account, [dict(r) for r in rows]) == 4
                await asyncio.sleep(0)
                got = await tx.find(Account, where={"owner_id": base}, order_by=["id"])
                assert [row_of(x) for x in got] == rows, f"{test} tx {i}"
                if fate == "rollback":
                    raise Rollback
                if fate == "integrity":
                    with pytest.raises(IntegrityError):
                        await tx.insert(Account, dict(rows[0], id=base + 50))
                    with pytest.raises(OrmError) as info:
                        await tx.count(Account)
                    assert not isinstance(info.value, IntegrityError)
                    return "aborted", base, owner, rows
                if fate == "error":
                    token = f"tok{i}"
                    with pytest.raises(OrmError) as info:
                        await tx._send(env.cast, {"s": token})
                    assert token in str(info.value)
                    raise Rollback
            return "committed", base, owner, rows

        outcomes = await asyncio.wait_for(
            asyncio.gather(*[work(i) for i in range(40)], return_exceptions=True), 60
        )
        expected = Mem()
        for i, outcome in enumerate(outcomes):
            if isinstance(outcome, Rollback):
                continue
            assert not isinstance(outcome, BaseException), f"{test} tx {i}: {outcome!r}"
            if outcome[0] == "committed":
                _, _, owner, rows = outcome
                expected = expected.put("owner", owner).put_many("account", rows)
        seen = load_mem(raw, FIRST, 2**31 - 1)
        assert seen == expected, (
            f"{test}: the committed transactions are not what the tables hold"
        )
        assert len(expected.owner) == 16 and len(expected.account) == 64
        await wait_idle(raw, test)
        await probe_after(env, "after")

    run(scenario, 8)


@pytest.mark.parametrize("bad", ["first", "middle", "last", "several"])
def test_a_failed_statement_of_a_flight_poisons_nobody(run, raw, flights, bad):
    """In ONE flight (a slow statement ahead makes the next callers share one) every
    statement has its own Sync: the failing ones get their own error and the others
    their own rows."""
    test = ctx_of("poison", bad)
    width = 24

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, 4)
        slow = sleep_query(orm)
        keys = sorted(common.account)
        for n in range(rounds(8)):
            positions = {
                "first": {0},
                "middle": {width // 2},
                "last": {width - 1},
                "several": {0, 3, 4, width // 2, width - 1},
            }[bad]
            plan = []
            for i in range(width):
                kind = (
                    "bad"
                    if i in positions
                    else ("get", "count", "cast", "missing", "json")[i % 5]
                )
                plan.append(kind)

            async def call(i, kind):
                key = keys[(n * 5 + i) % len(keys)]
                if kind == "bad":
                    token = f"poison-{n}-{i}"
                    try:
                        await orm._send(env.cast, {"s": token})
                    except OrmError as error:
                        return ("error", token in str(error), type(error) is OrmError)
                    return ("error", False, False)
                if kind == "get":
                    return (
                        "get",
                        row_of(await orm.get(Account, key)) == common.account[key],
                    )
                if kind == "count":
                    o = 1 + i % COMMON_OWNERS
                    return (
                        "count",
                        await orm.count(Account, {"owner_id": o}) == COMMON_PER_OWNER,
                    )
                if kind == "cast":
                    res = await orm._send(env.cast, {"s": str(i * 1000 + n)})
                    return ("cast", res["rows"] == [[i * 1000 + n]])
                if kind == "missing":
                    return ("missing", await orm.get(Account, FIRST - 5 - i) is None)
                body = json.loads(await orm.find_json(Account, where={"id": key}))
                return ("json", body == [common.account[key]])

            holder = asyncio.ensure_future(orm._send(slow, {"t": 0.006}))
            await asyncio.sleep(0)
            results = await asyncio.gather(*[call(i, k) for i, k in enumerate(plan)])
            await holder
            for i, (kind, res) in enumerate(zip(plan, results)):
                want = ("error", True, True) if kind == "bad" else (res[0], True)
                assert res == want, f"{test} round {n} position {i} ({kind}): {res}"
        await wait_idle(raw, test)
        await probe_after(env, "after")

    run(scenario, 4)
    assert flights.biggest >= width // 3, (
        f"{test}: no flight of {width // 3}+ statements (biggest {flights.biggest})"
    )


# -- 4. slow connections ---------------------------------------------------------------------


def test_flights_coalesce_while_connections_are_slow(run, raw, flights):
    """Connections held by ``pg_sleep`` make the callers queue: they leave together in
    flights, and each gets its own answer."""
    test = ctx_of("slow")
    pool_size = 4

    async def scenario(orm):
        common = reset(raw)
        env = make_env(orm, raw, common, test, pool_size)
        keys = sorted(common.account)
        rnd = random.Random(f"{SEED}/slow")
        for n in range(rounds(6)):
            held = [
                asyncio.ensure_future(sleeper(orm._pool, 0.02 + 0.01 * k))
                for k in range(pool_size - 1)
            ]
            await asyncio.sleep(0.005 if n else 0.05)

            async def caller(i):
                kind = rnd_kinds[i]
                key = keys[(n * 13 + i) % len(keys)]
                if kind == 0:
                    return row_of(await orm.get(Account, key)) == common.account[key]
                if kind == 1:
                    o = 1 + i % COMMON_OWNERS
                    return await orm.count(Account, {"owner_id": o}) == COMMON_PER_OWNER
                if kind == 2:
                    res = await orm._send(env.cast, {"s": str(i)})
                    return res["rows"] == [[i]]
                if kind == 3:
                    token = f"slow-{n}-{i}"
                    try:
                        await orm._send(env.cast, {"s": token})
                    except OrmError as error:
                        return token in str(error)
                    return False
                if kind == 4:
                    body = json.loads(await orm.find_json(Account, where={"id": key}))
                    return body == [common.account[key]]
                o = 1 + i % COMMON_OWNERS
                got = await orm.find(Owner, where={"id": o}, load=LOADS[i % 3])
                return [row_of(x) for x in got] == [
                    nested(common, "owner", common.owner[o], LOADS[i % 3])
                ]

            rnd_kinds = [rnd.randrange(6) for _ in range(48)]
            results = await asyncio.gather(*[caller(i) for i in range(48)])
            assert all(results), (
                f"{test} round {n}: {[i for i, r in enumerate(results) if not r]}"
            )
            await asyncio.gather(*held)
        await wait_idle(raw, test)
        await probe_after(env, "after")

    run(scenario, pool_size)
    assert flights.biggest >= 4, f"{test}: biggest flight {flights.biggest}"
    assert flights.statements > 2 * len(flights.sizes) or flights.biggest >= 8, (
        f"{test}: sizes {flights.sizes}"
    )


# -- 5. the raw driver -----------------------------------------------------------------------


async def fetch(conn, marker, n, sleep=0.0):
    cur = conn.cursor()
    await cur.execute(
        "SELECT g, %s::text FROM generate_series(1, %s::int) g, "
        "(SELECT pg_sleep(%s::float8)) s",
        (marker, n, sleep),
    )
    return [tuple(row) for row in await cur.fetchall()]


def expected_rows(marker, n):
    return [(g, marker) for g in range(1, n + 1)]


async def raw_call(conn, rnd, marker):
    """A call on a raw connection of a random kind: ``(coroutine, check(result))``."""
    kind = rnd.choice(("rows", "rows", "sleep", "pipeline", "pipeline-error", "multi"))
    n = rnd.choice((1, 5, 300, 3000, 3000, 25000))
    if kind == "rows":
        return fetch(conn, marker, n), lambda res: res == expected_rows(marker, n)
    if kind == "sleep":
        s = rnd.uniform(0.001, 0.006)
        return fetch(conn, marker, 2, s), lambda res: res == expected_rows(marker, 2)
    statements = [
        (f"SELECT %s::text, {i}", (f"{marker}-{i}",)) for i in range(rnd.randint(2, 6))
    ]
    if kind == "pipeline":

        async def pipe():
            return await conn.pipeline(statements)

        def check(results):
            return [[tuple(r) for r in x.rows] for x in results] == [
                [(f"{marker}-{i}", i)] for i in range(len(statements))
            ]

        return pipe(), check
    if kind == "pipeline-error":
        mid = len(statements) // 2
        statements[mid] = ("SELECT 1 / (%s::int - %s::int)", (3, 3))

        async def pipe():
            return await conn.pipeline(statements, raise_on_error=False)

        def check(results):
            if len(results) != len(statements):
                return False
            for i, x in enumerate(results):
                if i < mid:
                    # one implicit transaction: a failure takes the earlier results back
                    if x.error is not None and not isinstance(
                        x.error, asyncapi.PipelineAborted
                    ):
                        return False
                    if x.error is None and [tuple(r) for r in x.rows] != [
                        (f"{marker}-{i}", i)
                    ]:
                        return False
                elif i == mid:
                    if not isinstance(x.error, asyncapi.DataError):
                        return False
                elif not isinstance(x.error, asyncapi.PipelineAborted):
                    return False
            return True

        return pipe(), check

    async def many():
        cur = conn.cursor()
        await cur.execute("SELECT %s::text, g FROM generate_series(1, 3) g", (marker,))
        first = [tuple(r) for r in await cur.fetchmany(2)]
        rest = [tuple(r) for r in await cur.fetchall()]
        return first + rest

    return many(), lambda res: res == [(marker, g) for g in (1, 2, 3)]


@pytest.mark.parametrize("autocommit", [True, False])
def test_raw_connection_is_usable_after_every_cancellation(
    loop_run, dsn, raw, schema, autocommit
):
    test = ctx_of("raw-conn", f"autocommit={autocommit}")

    async def main():
        rnd = random.Random(f"{SEED}/raw/{autocommit}")
        conn = await asyncapi.connect(dsn)
        conn.autocommit = autocommit
        chaos = Chaos(p=1.0)
        cut = done = 0
        for i in range(rounds(150)):
            marker = f"v{i}"
            work, check = await raw_call(conn, rnd, marker)
            ok, value = await guarded(work, chaos.pick(rnd))
            if ok:
                done += 1
                assert check(value), f"{test} call {i}: wrong answer {str(value)[:200]}"
            else:
                cut += 1
            if not autocommit:
                await conn.rollback()
            follow = f"f{i}"
            n = rnd.choice((1, 4, 700))
            assert await fetch(conn, follow, n) == expected_rows(follow, n), (
                f"{test} call {i}: the statement after a cut one got another's rows"
            )
        assert cut and done, f"{test}: cut {cut}, done {done}"
        if not autocommit:
            await conn.rollback()
        await wait_idle(raw, test)
        await conn.close()

    loop_run(main)


def test_raw_pool_connections_are_reusable_after_cancellation(
    loop_run, dsn, raw, schema
):
    test = ctx_of("raw-pool")
    size = 4

    async def main():
        pool = asyncapi.create_pool(dsn, max_size=size, autocommit=True)
        chaos = Chaos(p=0.6)

        async def worker(w):
            rnd = random.Random(f"{SEED}/rawpool/{w}")
            for i in range(rounds(25)):
                marker = f"p{w}-{i}"
                n = rnd.choice((1, 50, 2000))
                sleep = rnd.choice((0.0, 0.0, 0.003))
                style = rnd.randrange(3)

                async def use():
                    if style == 0:
                        async with pool.acquire() as conn:
                            return await fetch(conn, marker, n, sleep)
                    conn = await pool.acquire()
                    try:
                        return await fetch(conn, marker, n, sleep)
                    finally:
                        if style == 2 and rnd.random() < 0.3:
                            await pool.discard(conn)
                        else:
                            pool.release(conn)

                ok, value = await guarded(use(), chaos.pick(rnd))
                if ok:
                    assert value == expected_rows(marker, n), (
                        f"{test} worker {w} call {i}"
                    )

        with Peak(dsn) as peak:
            await asyncio.gather(*[worker(w) for w in range(10)])
            probes = await asyncio.gather(
                *[_pooled_fetch(pool, f"after-{j}", 10 + j) for j in range(2 * size)]
            )
        assert probes == [
            expected_rows(f"after-{j}", 10 + j) for j in range(2 * size)
        ], test
        assert peak.peak <= size + 2, f"{test}: {peak.peak} backends"
        await wait_idle(raw, test)
        await pool.close()

    loop_run(main)


async def _pooled_fetch(pool, marker, n):
    async with pool.acquire() as conn:
        return await fetch(conn, marker, n)


def test_raw_tasks_sharing_one_connection(loop_run, dsn, raw, schema):
    """A connection used by several tasks at once: a statement waits for the one before
    it (also when that one was cut), and nobody gets another's rows."""
    test = ctx_of("raw-shared")

    async def main():
        conn = await asyncapi.connect(dsn)
        conn.autocommit = True
        chaos = Chaos(p=0.5)

        async def worker(w):
            rnd = random.Random(f"{SEED}/shared/{w}")
            for i in range(rounds(25)):
                marker = f"s{w}-{i}"
                work, check = await raw_call(conn, rnd, marker)
                ok, value = await guarded(work, chaos.pick(rnd))
                if ok:
                    assert check(value), (
                        f"{test} worker {w} call {i}: {str(value)[:200]}"
                    )

        await asyncio.gather(*[worker(w) for w in range(8)])
        assert await fetch(conn, "last", 5) == expected_rows("last", 5)
        await wait_idle(raw, test)
        await conn.close()

    loop_run(main)


def test_raw_prepared_and_pipelined_queries_with_cancellations(
    loop_run, dsn, raw, schema
):
    """Prepared queries (their own pool), ``run_pipelined`` on pooled connections and a
    failing statement, cut at random: each caller gets its own rows or its own error."""
    test = ctx_of("raw-prepared")
    size = 3

    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=size, max_overflow=0)
        pool = asyncapi.create_pool(dsn, max_size=size, autocommit=True)
        series = func.generate_series(1, bindparam("n", type_=Integer)).column_valued(
            "g"
        )
        query = prepare(
            engine, select(series, cast(bindparam("m", type_=String), String))
        )
        divide = prepare(
            engine, select(literal_column("1").op("/")(bindparam("d", type_=Integer)))
        )
        chaos = Chaos(p=0.5)

        async def worker(w):
            rnd = random.Random(f"{SEED}/prep/{w}")
            for i in range(rounds(30)):
                marker = f"q{w}-{i}"
                n = rnd.choice((1, 20, 800))
                kind = rnd.choice(("all", "pipelined", "pipelined-error"))

                if kind == "all":

                    async def call():
                        return [tuple(r) for r in await query.all(n=n, m=marker)]

                    want = expected_rows(marker, n)
                elif kind == "pipelined":

                    async def call():
                        async with pool.acquire() as conn:
                            out = await run_pipelined(
                                conn,
                                [
                                    (query, {"n": n, "m": marker}),
                                    (query, {"n": 2, "m": marker + "b"}),
                                ],
                            )
                        return [[tuple(r) for r in rows] for rows in out]

                    want = [expected_rows(marker, n), expected_rows(marker + "b", 2)]
                else:

                    async def call():
                        async with pool.acquire() as conn:
                            try:
                                await run_pipelined(
                                    conn,
                                    [
                                        (query, {"n": 3, "m": marker}),
                                        (divide, {"d": 0}),
                                        (query, {"n": 1, "m": "x"}),
                                    ],
                                )
                            except sa.exc.DBAPIError as error:
                                return type(error).__name__
                        return "no error"

                    want = "DataError"
                ok, value = await guarded(call(), chaos.pick(rnd))
                if ok:
                    assert value == want, (
                        f"{test} worker {w} call {i} {kind}: {str(value)[:200]}"
                    )

        with Peak(dsn) as peak:
            await asyncio.gather(*[worker(w) for w in range(8)])
            for j in range(2 * size):
                assert [
                    tuple(r) for r in await query.all(n=3, m=f"end{j}")
                ] == expected_rows(f"end{j}", 3)
            assert await _pooled_fetch(pool, "end", 4) == expected_rows("end", 4)
        assert peak.peak <= 2 * size + 2, f"{test}: {peak.peak} backends"
        await wait_idle(raw, test)
        await pool.close()
        await engine.dispose()

    loop_run(main)


def test_closing_a_connection_leaves_no_unretrieved_future(loop_run, dsn, schema):
    """A statement is cut in flight, a second caller waits for the connection to be free
    (``_settle``) and the connection is closed: the waiter gets ``connection is closed``
    and no future is left with an exception nobody retrieved (asyncio logs those when
    they are freed). Defect, present before the campaign: ``_ConnState._abort`` sets the
    exception on the future ``_settle`` created and ``asyncio.wait`` never retrieves it."""

    async def main():
        conn = await asyncapi.connect(dsn)
        conn.autocommit = True
        cut = asyncio.ensure_future(conn.cursor().execute("SELECT pg_sleep(0.3)"))
        await asyncio.sleep(0.05)
        cut.cancel()
        await asyncio.gather(cut, return_exceptions=True)

        async def waiter():
            await conn.cursor().execute("SELECT 1")

        second = asyncio.ensure_future(waiter())
        await asyncio.sleep(0.05)
        await conn.close()
        outcome = await asyncio.gather(second, return_exceptions=True)
        assert isinstance(outcome[0], asyncapi.InterfaceError), outcome
        del second, outcome

    loop_run(main, strict=True)


def test_closing_the_orm_releases_the_callers_waiting_for_a_connection(run, raw):
    """``orm.close()`` while callers wait for the pool's only connection: every one of
    them comes back (with an error, or its rows), none waits for ever. Defect, present
    before the campaign: ``Pool.close`` never wakes the semaphore's waiters and a
    release after it returns without waking them either."""
    test = ctx_of("close-with-waiters")

    async def scenario(orm):
        reset(raw)
        slow = sleep_query(orm)
        holder = asyncio.ensure_future(orm._send(slow, {"t": 0.15}))
        await asyncio.sleep(0.02)

        async def transaction(i):
            async with orm.transaction() as tx:
                return await tx.count(Account, {"owner_id": 1})

        calls = (
            [
                orm.find_json(Owner, where={"id": 1 + i % 6}, load=LOADS[2])
                for i in range(6)
            ]
            + [orm.find(Owner, load=LOADS[1]) for _ in range(3)]
            + [transaction(i) for i in range(3)]
            + [
                orm.insert(
                    Account, {"id": FIRST + i, "email": f"cl-{i}", "marker": "c"}
                )
                for i in range(3)
            ]
        )
        tasks = [asyncio.ensure_future(call) for call in calls]
        await asyncio.sleep(0.02)
        await orm.close()
        done, pending = await asyncio.wait([holder, *tasks], timeout=3)
        for task in pending:
            task.cancel()
        assert not pending, (
            f"{test}: {len(pending)} of {len(tasks) + 1} callers still wait 3 s after close()"
        )
        for task in done:
            error = task.exception()
            assert error is None or isinstance(error, (OrmError, asyncapi.Error)), (
                f"{test}: {error!r}"
            )

    run(scenario, 1)
