"""A long mixed-load soak of ONE ``Orm`` (opt-in: ``PGFLOWRS_SOAK_SECONDS``).

Skipped unless ``PGFLOWRS_SOAK_SECONDS`` is a positive number of seconds. It drives one
``Orm`` at ``PGFLOWRS_SOAK_RATE`` (default 1500) operations a second, open loop, for that
long, on asyncio and on uvloop (``PGFLOWRS_SOAK_LOOPS=asyncio`` / ``uvloop`` picks one),
with a mix of ``get``, ``find`` (where / order / limit / projection), ``find_json``,
``find(load=...)``, ``count``, ``insert``, ``insert_many``, ``update``, ``update_where``,
``delete``, integrity violations on purpose and transactions (commit, rollback, a failing
statement inside, reads of their own writes), many of them in ``gather`` bursts so the
facade coalesces them. On top of that:

* random cancellations: tasks cancelled after 0-3 ms, in the middle of reads and
  writes;
* random connection kills: ``pg_terminate_backend`` of one of the Orm's backends every
  few seconds.

What is verified:

* every result against a model kept in Python (each *lane* owns disjoint ids and is used by
  one operation at a time, so the model is exact) and, at the end, the model against a
  psycopg2 ``SELECT`` of both tables;
* a write that was cancelled or hit a kill has an unknown outcome: its lane is retired and
  the database must hold exactly the state before OR the state after it (all or nothing,
  the transaction's rows together);
* a call never hangs (each is under a guard: a hang is a failure), and a failure is only
  ever a cancellation, an ``IntegrityError`` that was provoked, or an ``OrmError`` while
  a kill is in progress;
* no leaked tasks, futures or flights when the load stops, the pool holds every slot,
  no backend is ``idle in transaction`` (sampled during the run: none for more than 5 s;
  at the end: none), the number of backends stays within the pool size and the resident
  memory does not keep growing (the mean of the last fifth of the run against the mean of
  the second fifth, within ``PGFLOWRS_SOAK_RSS_MB`` megabytes, default 40).

``PGFLOWRS_SOAK_POOL`` (default 8) is the pool size, ``PGFLOWRS_SOAK_SEED`` the seed,
``PGFLOWRS_SOAK_KILL_EVERY`` the mean seconds between kills (default 6, 0 = none),
``PGFLOWRS_SOAK_REPORT`` a file the JSON summary is written to (it is printed too).
Run with ``-s`` to see the progress lines, e.g.::

    PGFLOWRS_SOAK_SECONDS=600 pytest tests/test_soak.py -s -k asyncio
"""

import asyncio
import collections
import gc
import hashlib
import json
import os
import random
import re
import threading
import time

import pytest

SECONDS = float(os.environ.get("PGFLOWRS_SOAK_SECONDS", "0") or 0)
pytestmark = pytest.mark.skipif(
    SECONDS <= 0, reason="opt-in: set PGFLOWRS_SOAK_SECONDS to a positive number"
)

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import CheckConstraint, ForeignKey, Integer, String, create_engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column, relationship

from pgflowrs import asyncapi
from pgflowrs.orm import IntegrityError, Orm, OrmError

RATE = float(os.environ.get("PGFLOWRS_SOAK_RATE", "1500"))
POOL = int(os.environ.get("PGFLOWRS_SOAK_POOL", "8"))
SEED = int(os.environ.get("PGFLOWRS_SOAK_SEED", "20261210"))
KILL_EVERY = float(os.environ.get("PGFLOWRS_SOAK_KILL_EVERY", "6"))
RSS_MB = float(os.environ.get("PGFLOWRS_SOAK_RSS_MB", "40"))
REPORT = os.environ.get("PGFLOWRS_SOAK_REPORT", "")
LOOPS = [
    kind
    for kind in os.environ.get("PGFLOWRS_SOAK_LOOPS", "asyncio,uvloop").split(",")
    if kind
]
GUARD = 30.0  # seconds one operation may take before it counts as hung
MAX_INFLIGHT = 3000
LANE_SLOTS = 40  # accounts per lane
ITEM_SLOTS = 4  # items per account


class Base(DeclarativeBase):
    pass


class Acct(Base):
    __tablename__ = "sk_acct"
    __table_args__ = (CheckConstraint("balance >= 0", name="sk_acct_balance"),)
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    lane = mapped_column(Integer, nullable=False, index=True)
    email = mapped_column(String, nullable=False, unique=True)
    balance = mapped_column(Integer, nullable=False)
    label = mapped_column(String)
    items = relationship("Item", back_populates="acct")


class Item(Base):
    __tablename__ = "sk_item"
    id = mapped_column(Integer, primary_key=True, autoincrement=False)
    lane = mapped_column(Integer, nullable=False, index=True)
    acct_id = mapped_column(ForeignKey("sk_acct.id"), nullable=False)
    sku = mapped_column(String, nullable=False)
    qty = mapped_column(Integer)
    acct = relationship("Acct", back_populates="items")


LABELS = ("a", "é✓", "q\"uo'te", "back\\slash", "", "x y", None)
ACCT_COLUMNS = ("id", "lane", "email", "balance", "label")
ITEM_COLUMNS = ("id", "lane", "acct_id", "sku", "qty")
KILL_TEXT = re.compile(
    r"terminat|closed|connection|server|reset|broken pipe|lost|EOF", re.IGNORECASE
)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _rss_mb():
    with open("/proc/self/statm") as f:
        return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(
        dsn.replace("postgresql://", "postgresql+psycopg2://", 1),
        connect_args={"application_name": "oracle"},
    )
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _truncate(dsn):
    conn = psycopg2.connect(dsn, application_name="oracle")
    conn.autocommit = True
    try:
        conn.cursor().execute("TRUNCATE sk_item, sk_acct")
    finally:
        conn.close()


class Lane:
    """The rows one lane owns, as they must be in the database."""

    __slots__ = (
        "acct",
        "dead",
        "id",
        "item",
        "lock",
        "next_acct",
        "next_item",
        "uses",
    )

    def __init__(self, ident):
        self.id = ident
        self.acct = {}
        self.item = {}
        self.lock = asyncio.Lock()
        self.next_acct = 0
        self.next_item = 0
        self.dead = False
        self.uses = 0

    def acct_id(self, k):
        return self.id * 1000 + k

    def item_id(self, k):
        return self.id * 100000 + k

    def snapshot(self):
        return (
            {k: dict(v) for k, v in self.acct.items()},
            {k: dict(v) for k, v in self.item.items()},
        )


def _digest(state):
    """A fixed-size stand-in for a lane's (accts, items) state."""
    accts, items = state
    dumped = json.dumps(
        [sorted(accts.items()), sorted(items.items())], sort_keys=True, default=str
    )
    return hashlib.md5(dumped.encode()).digest()


def _diff(got, want):
    """A short account of how two results differ."""
    if isinstance(got, list) and isinstance(want, list):
        for index, (g, w) in enumerate(zip(got, want)):
            if g != w:
                return f"first difference at [{index}] of {len(got)}/{len(want)}: got {g!r}, want {w!r}"
        return f"lengths {len(got)} / {len(want)}: extra got {got[len(want) :][:2]!r}, extra want {want[len(got) :][:2]!r}"
    if isinstance(got, dict) and isinstance(want, dict):
        return (
            f"only got {sorted(set(got) - set(want))} only want {sorted(set(want) - set(got))} "
            f"differ {[(k, got[k], want[k]) for k in got if k in want and got[k] != want[k]][:3]}"
        )
    return f"got {got!r}, want {want!r}"


class Ctx:
    """What an operation tells the harness: the states its write may leave behind."""

    __slots__ = ("error", "states")

    def __init__(self):
        self.states = None
        self.error = None


class Soak:
    def __init__(self, orm, dsn, rng, kind):
        self.orm = orm
        self.dsn = dsn
        self.rng = rng
        self.kind = kind
        self.lanes = []
        self.retired = []  # (lane id, [candidate (acct, item) states])
        self.next_lane = 1
        self.counts = collections.Counter()
        self.history = collections.defaultdict(lambda: collections.deque(maxlen=8))
        self.failures = []
        self.shed = 0
        self.kill_until = 0.0
        self.kills = 0
        self.unknown_outcomes = 0
        for _ in range(max(64, int(RATE // 8))):
            self.new_lane()

    # -- lanes -------------------------------------------------------------------------

    def new_lane(self):
        lane = Lane(self.next_lane)
        self.next_lane += 1
        self.lanes.append(lane)
        return lane

    def retire(self, lane, candidates, why=""):
        """The lane's last operation has an unknown outcome: the database must hold
        one of ``candidates`` (acct, item) states for it."""
        lane.dead = True
        self.unknown_outcomes += 1
        # a retired lane costs a few hashes, not its rows (the first ones keep them, to
        # say what differed): the harness must not be what makes memory grow
        keep = candidates if len(self.retired) < 100 else None
        self.retired.append((lane.id, [_digest(c) for c in candidates], keep, why))
        self.history.pop(lane.id, None)
        self.lanes[:] = [other for other in self.lanes if other is not lane]
        self.new_lane()

    def fail(self, message):
        if len(self.failures) < 50:
            self.failures.append(message)

    # -- the verification helpers -----------------------------------------------------

    def expect(self, what, got, want):
        if got != want:
            found = re.search(r"lane (\d+)", what)
            tail = ""
            if found:
                tail = f" history={list(self.history.get(int(found.group(1)), ()))}"
            self.fail(f"{what}: {_diff(got, want)}{tail}")

    @staticmethod
    def rows(model_rows):
        return [model_rows[k] for k in sorted(model_rows)]

    @staticmethod
    def as_dict(record):
        return dict(record._asdict())

    def pick(self):
        lanes = self.lanes
        for _ in range(8):
            lane = lanes[self.rng.randrange(len(lanes))]
            if not lane.lock.locked():
                return lane
        return None

    # -- operations ---------------------------------------------------------------------
    # ``ctx.states`` is set before a write is sent: the (before, after) states of the
    # lane's rows, one of which the database holds whatever happens to the call.

    def new_acct(self, lane):
        if lane.next_acct >= LANE_SLOTS:
            return None
        k = lane.next_acct
        lane.next_acct += 1
        ident = lane.acct_id(k)
        return {
            "id": ident,
            "lane": lane.id,
            "email": f"a{ident}@soak",
            "balance": self.rng.randrange(0, 1000),
            "label": self.rng.choice(LABELS),
        }

    def new_item(self, lane, acct_id):
        k = lane.next_item
        lane.next_item += 1
        return {
            "id": lane.item_id(k),
            "lane": lane.id,
            "acct_id": acct_id,
            "sku": f"sku-{k}-é",
            "qty": self.rng.choice((None, 0, 1, 7, 100)),
        }

    async def op_get(self, lane, ctx):
        rng = self.rng
        if lane.acct and rng.random() < 0.8:
            ident = rng.choice(sorted(lane.acct))
        else:
            ident = lane.acct_id(rng.randrange(LANE_SLOTS))
        got = await self.orm.get(Acct, ident)
        self.expect(
            f"get lane {lane.id} acct {ident}",
            None if got is None else self.as_dict(got),
            lane.acct.get(ident),
        )

    async def op_get_burst(self, lane, ctx):
        """Many gets at once: they share flights."""
        orm = self.orm
        ids = [lane.acct_id(k) for k in range(12)]
        results = await asyncio.gather(*[orm.get(Acct, i) for i in ids])
        for ident, got in zip(ids, results):
            self.expect(
                f"burst get lane {lane.id} acct {ident}",
                None if got is None else self.as_dict(got),
                lane.acct.get(ident),
            )

    async def op_find(self, lane, ctx):
        orm, rng = self.orm, self.rng
        shape = rng.randrange(5)
        rows = self.rows(lane.acct)
        if shape == 0:
            got = await orm.find(Acct, where={"lane": lane.id}, order_by=["id"])
            want = rows
        elif shape == 1:
            got = await orm.find(
                Acct,
                where={"lane": lane.id},
                order_by=["-balance", "id"],
                limit=5,
                offset=1,
            )
            want = sorted(rows, key=lambda r: (-r["balance"], r["id"]))[1:6]
        elif shape == 2:
            got = await orm.find(
                Acct,
                where={"lane": lane.id, "balance": ("ge", 500)},
                columns=["id", "balance"],
            )
            want = [
                {"id": r["id"], "balance": r["balance"]}
                for r in rows
                if r["balance"] >= 500
            ]
        elif shape == 3:
            got = await orm.find(
                Acct, where={"lane": lane.id, "label": ("isnull", True)}
            )
            want = [r for r in rows if r["label"] is None]
        else:
            got = await orm.find(
                Acct, where={"lane": lane.id, "id": ("in", [r["id"] for r in rows[:3]])}
            )
            want = rows[:3]
        self.expect(
            f"find[{shape}] lane {lane.id}", [self.as_dict(r) for r in got], want
        )

    async def op_count(self, lane, ctx):
        got = await self.orm.count(Item, {"lane": lane.id})
        self.expect(f"count lane {lane.id}", got, len(lane.item))

    async def op_find_json(self, lane, ctx):
        body = await self.orm.find_json(Acct, where={"lane": lane.id}, order_by=["id"])
        self.expect(f"find_json lane {lane.id}", json.loads(body), self.rows(lane.acct))

    async def op_load(self, lane, ctx):
        got = await self.orm.find(
            Acct, where={"lane": lane.id}, order_by=["id"], load={"items": {}}
        )
        want = []
        for acct in self.rows(lane.acct):
            items = [i for i in self.rows(lane.item) if i["acct_id"] == acct["id"]]
            want.append((acct, items))
        have = [
            (
                {k: v for k, v in self.as_dict(r).items() if k != "items"},
                [self.as_dict(i) for i in r.items],
            )
            for r in got
        ]
        self.expect(f"load lane {lane.id}", have, want)

    async def op_insert(self, lane, ctx):
        row = self.new_acct(lane)
        if row is None:
            return await self.op_find(lane, ctx)
        before = lane.snapshot()
        after = lane.snapshot()
        after[0][row["id"]] = row
        ctx.states = (before, after)
        got = await self.orm.insert(Acct, dict(row))
        lane.acct[row["id"]] = row
        self.expect(f"insert lane {lane.id}", self.as_dict(got), row)

    async def op_insert_many(self, lane, ctx):
        accts, items = [], []
        for _ in range(self.rng.choice((2, 9, 30))):
            row = self.new_acct(lane)
            if row is None:
                break
            accts.append(row)
        if not accts:
            return await self.op_find(lane, ctx)
        for acct in accts:
            for _ in range(self.rng.randrange(0, ITEM_SLOTS)):
                items.append(self.new_item(lane, acct["id"]))
        before = lane.snapshot()
        after = lane.snapshot()
        for row in accts:
            after[0][row["id"]] = row
        for row in items:
            after[1][row["id"]] = row
        ctx.states = (before, after)
        async with self.orm.transaction() as tx:
            n = await tx.insert_many(Acct, [dict(r) for r in accts])
            m = await tx.insert_many(Item, [dict(r) for r in items]) if items else 0
        lane.acct.update({r["id"]: r for r in accts})
        lane.item.update({r["id"]: r for r in items})
        self.expect(f"insert_many lane {lane.id}", (n, m), (len(accts), len(items)))

    async def op_update(self, lane, ctx):
        if not lane.acct:
            return await self.op_find(lane, ctx)
        ident = self.rng.choice(sorted(lane.acct))
        changes = {
            "balance": self.rng.randrange(0, 1000),
            "label": self.rng.choice(LABELS),
        }
        before = lane.snapshot()
        after = lane.snapshot()
        after[0][ident].update(changes)
        ctx.states = (before, after)
        got = await self.orm.update(Acct, ident, changes)
        lane.acct[ident].update(changes)
        self.expect(f"update lane {lane.id}", self.as_dict(got), lane.acct[ident])

    async def op_update_where(self, lane, ctx):
        if not lane.acct:
            return await self.op_find(lane, ctx)
        before = lane.snapshot()
        after = lane.snapshot()
        want = 0
        for row in after[0].values():
            if row["balance"] < 500:
                row["label"] = "bumped"
                want += 1
        ctx.states = (before, after)
        n = await self.orm.update_where(
            Acct, {"lane": lane.id, "balance": ("lt", 500)}, {"label": "bumped"}
        )
        for row in lane.acct.values():
            if row["balance"] < 500:
                row["label"] = "bumped"
        self.expect(f"update_where lane {lane.id}", n, want)

    async def op_delete(self, lane, ctx):
        if not lane.item and not lane.acct:
            return await self.op_find(lane, ctx)
        before = lane.snapshot()
        after = lane.snapshot()
        if lane.item and self.rng.random() < 0.7:
            ident = self.rng.choice(sorted(lane.item))
            del after[1][ident]
            ctx.states = (before, after)
            gone = await self.orm.delete(Item, ident)
            del lane.item[ident]
            self.expect(f"delete item lane {lane.id}", gone, True)
            return
        ident = self.rng.choice(sorted(lane.acct))
        if any(i["acct_id"] == ident for i in lane.item.values()):
            ctx.states = (before, before)
            try:
                await self.orm.delete(Acct, ident)
            except IntegrityError:
                self.counts["provoked_integrity"] += 1
            else:
                self.fail(f"delete of acct {ident} with items did not violate the key")
            return
        del after[0][ident]
        ctx.states = (before, after)
        gone = await self.orm.delete(Acct, ident)
        del lane.acct[ident]
        self.expect(f"delete acct lane {lane.id}", gone, True)

    async def op_violation(self, lane, ctx):
        """A duplicate email and a negative balance: both refused, nothing changes."""
        row = self.new_acct(lane)
        if row is None or not lane.acct:
            return await self.op_find(lane, ctx)
        before = lane.snapshot()
        ctx.states = (before, before)
        victim = lane.acct[self.rng.choice(sorted(lane.acct))]
        for bad in (dict(row, email=victim["email"]), dict(row, balance=-1)):
            try:
                await self.orm.insert(Acct, bad)
            except IntegrityError:
                self.counts["provoked_integrity"] += 1
            else:
                self.fail(f"a violating insert succeeded in lane {lane.id}: {bad}")
        lane.next_acct -= 1  # the id was never used

    async def op_transaction(self, lane, ctx):
        rng = self.rng
        orm = self.orm
        mode = rng.choice(("commit", "commit", "rollback", "violate", "readonly"))
        if mode == "readonly":
            async with orm.transaction() as tx:
                got = await tx.find(Acct, where={"lane": lane.id}, order_by=["id"])
                again = await tx.count(Acct, {"lane": lane.id})
            self.expect(
                f"readonly tx lane {lane.id}",
                ([self.as_dict(r) for r in got], again),
                (self.rows(lane.acct), len(lane.acct)),
            )
            return
        new = self.new_acct(lane)
        if new is None or not lane.acct:
            return await self.op_find(lane, ctx)
        ident = rng.choice(sorted(lane.acct))
        changes = {"balance": rng.randrange(0, 1000)}
        item = self.new_item(lane, ident)
        before = lane.snapshot()
        after = lane.snapshot()
        after[0][new["id"]] = new
        after[0][ident].update(changes)
        after[1][item["id"]] = item
        ctx.states = (before, after if mode == "commit" else before)
        if mode == "commit":
            async with orm.transaction() as tx:
                await tx.insert(Acct, dict(new))
                got = await tx.get(Acct, new["id"])
                self.expect(f"tx own write lane {lane.id}", self.as_dict(got), new)
                await tx.update(Acct, ident, changes)
                await tx.insert(Item, dict(item))
                listed = await tx.find(Item, where={"acct_id": ident})
                self.expect(
                    f"tx own item lane {lane.id}",
                    item["id"] in [r.id for r in listed],
                    True,
                )
            lane.acct[new["id"]] = new
            lane.acct[ident].update(changes)
            lane.item[item["id"]] = item
        elif mode == "rollback":
            try:
                async with orm.transaction() as tx:
                    await tx.insert(Acct, dict(new))
                    await tx.update(Acct, ident, changes)
                    await tx.insert(Item, dict(item))
                    raise RuntimeError("rollback please")
            except RuntimeError as error:
                if "rollback please" not in str(error):
                    raise
            lane.next_acct -= 1
            lane.next_item -= 1
        else:
            victim = lane.acct[ident]
            try:
                async with orm.transaction() as tx:
                    await tx.insert(Acct, dict(new))
                    await tx.update(Acct, ident, changes)
                    await tx.insert(
                        Acct, dict(new, id=new["id"] + 500, email=victim["email"])
                    )
            except IntegrityError:
                self.counts["provoked_integrity"] += 1
            else:
                self.fail(f"a violating transaction committed in lane {lane.id}")
            lane.next_acct -= 1
            lane.next_item -= 1

    OPS = (
        (op_get, 14),
        (op_get_burst, 6),
        (op_find, 12),
        (op_count, 4),
        (op_find_json, 7),
        (op_load, 7),
        (op_insert, 11),
        (op_insert_many, 3),
        (op_update, 9),
        (op_update_where, 3),
        (op_delete, 5),
        (op_violation, 3),
        (op_transaction, 11),
    )
    READS = frozenset(
        {"op_get", "op_get_burst", "op_find", "op_count", "op_find_json", "op_load"}
    )

    # -- running one operation ----------------------------------------------------------

    async def run_one(self, lane):
        rng = self.rng
        op = rng.choices([o for o, _ in self.OPS], [w for _, w in self.OPS])[0]
        name = op.__name__
        ctx = Ctx()
        cancel_after = None
        if rng.random() < 0.03:
            cancel_after = rng.choice((0, 0.0005, 0.001, 0.002, 0.003))
        started = time.monotonic()
        outcome = "ok"
        try:
            task = asyncio.ensure_future(op(self, lane, ctx))
            if cancel_after is not None:
                await asyncio.sleep(cancel_after)
                task.cancel()
            try:
                async with asyncio.timeout(GUARD):
                    await asyncio.wait([task])
            except TimeoutError:
                self.fail(f"{name} on lane {lane.id} hung for {GUARD}s")
                task.cancel()
                outcome = "failed"
            else:
                if task.cancelled():
                    outcome = "cancelled"
                    self.counts["cancelled"] += 1
                elif task.exception() is not None:
                    ctx.error = task.exception()
                    outcome = self.classify(name, lane, task.exception(), started)
        except BaseException as exc:  # noqa: BLE001
            self.fail(f"{name} lane {lane.id}: harness error {exc!r}")
            outcome = "failed"
        self.counts[name] += 1
        self.history[lane.id].append((name, outcome, repr(ctx.error)[:120]))
        if outcome != "ok" and name not in self.READS:
            # the write may or may not have happened: the lane's rows are now either
            # the state before or the state after it
            self.retire(
                lane,
                list(ctx.states or [lane.snapshot()]),
                f"{name} {outcome} {ctx.error!r}",
            )

    def classify(self, name, lane, error, started):
        now = time.monotonic()
        near_kill = (
            self.kill_until > 0
            and started < self.kill_until + 3.0
            and (now < self.kill_until + 3.0)
        )
        if isinstance(error, OrmError) and near_kill and KILL_TEXT.search(str(error)):
            self.counts["killed"] += 1
            return "killed"
        self.fail(f"{name} lane {lane.id}: {error.__class__.__name__}: {error}")
        return "failed"

    # -- the final comparison -----------------------------------------------------------

    def database_rows(self):
        conn = psycopg2.connect(self.dsn, application_name="oracle")
        try:
            cur = conn.cursor()
            out = {}
            for table, columns in (
                ("sk_acct", ACCT_COLUMNS),
                ("sk_item", ITEM_COLUMNS),
            ):
                cur.execute(f"SELECT {', '.join(columns)} FROM {table} ORDER BY id")
                by_lane = collections.defaultdict(dict)
                for values in cur.fetchall():
                    row = dict(zip(columns, values))
                    by_lane[row["lane"]][row["id"]] = row
                out[table] = by_lane
            return out
        finally:
            conn.close()

    def verify_final(self):
        found = self.database_rows()
        accts, items = found["sk_acct"], found["sk_item"]
        known = set()
        for lane in self.lanes:
            known.add(lane.id)
            self.expect(
                f"final accts of lane {lane.id}", accts.get(lane.id, {}), lane.acct
            )
            self.expect(
                f"final items of lane {lane.id}", items.get(lane.id, {}), lane.item
            )
        for lane_id, digests, candidates, why in self.retired:
            known.add(lane_id)
            state = (accts.get(lane_id, {}), items.get(lane_id, {}))
            if _digest(state) not in digests:
                diffs = []
                for n, candidate in enumerate(candidates or ()):
                    for t, table in enumerate(("acct", "item")):
                        have, want = state[t], candidate[t]
                        diffs.append(
                            f"cand{n}.{table}: only db {sorted(set(have) - set(want))} "
                            f"only model {sorted(set(want) - set(have))} differ "
                            f"{[(k, have[k], want[k]) for k in have if k in want and have[k] != want[k]][:2]}"
                        )
                self.fail(
                    f"retired lane {lane_id} ({why}): neither all nor nothing of its "
                    f"last operation: " + "; ".join(diffs)
                )
        stray = (set(accts) | set(items)) - known
        if stray:
            self.fail(f"rows of lanes nobody used: {sorted(stray)[:10]}")


def _backends(dsn):
    conn = psycopg2.connect(dsn, application_name="oracle")
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT pid, state, extract(epoch FROM now() - state_change) "
            "FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() AND application_name <> 'oracle'"
        )
        return cur.fetchall()
    finally:
        conn.close()


def _killer(dsn, stop, soak, rng):
    conn = psycopg2.connect(dsn, application_name="oracle")
    conn.autocommit = True
    cur = conn.cursor()
    try:
        while not stop.wait(rng.uniform(0.5, 1.5) * KILL_EVERY):
            cur.execute(
                "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() AND application_name <> 'oracle'"
            )
            pids = [row[0] for row in cur.fetchall()]
            if not pids:
                continue
            victims = rng.sample(pids, min(len(pids), rng.choice((1, 1, 2))))
            soak.kill_until = time.monotonic() + 1.0
            for pid in victims:
                cur.execute("SELECT pg_terminate_backend(%s)", (pid,))
                soak.kills += 1
            soak.kill_until = time.monotonic() + 2.0
    finally:
        conn.close()


async def _drive(orm, dsn, kind):
    rng = random.Random(f"{SEED}-{kind}")
    soak = Soak(orm, dsn, rng, kind)
    loop = asyncio.get_running_loop()
    stop = threading.Event()
    killer = None
    if KILL_EVERY > 0:
        killer = threading.Thread(
            target=_killer,
            args=(dsn, stop, soak, random.Random(rng.random())),
            daemon=True,
        )
        killer.start()

    # warm up the plans and the pool before the baseline memory is taken
    await orm.get(Acct, 1)

    tasks = set()
    samples = []  # (t, rss, backends, tasks)
    backend_max = 0
    started = loop.time()
    deadline = started + SECONDS
    next_sample = started + 2.0
    credit = 0.0
    last = started
    issued = 0

    def done(task):
        tasks.discard(task)

    while True:
        now = loop.time()
        if now >= deadline:
            break
        credit += (now - last) * RATE
        last = now
        while credit >= 1.0:
            credit -= 1.0
            if len(tasks) >= MAX_INFLIGHT:
                soak.shed += 1
                continue
            lane = soak.pick()
            if lane is None:
                soak.shed += 1
                continue
            lane.uses += 1

            async def go(lane=lane):
                async with lane.lock:
                    if not lane.dead:  # retired while this operation waited for it
                        await soak.run_one(lane)

            task = loop.create_task(go())
            tasks.add(task)
            task.add_done_callback(done)
            issued += 1
        if now >= next_sample:
            next_sample = now + 5.0
            backends = await loop.run_in_executor(None, _backends, dsn)
            backend_max = max(backend_max, len(backends))
            for pid, state, age in backends:
                if state and state.startswith("idle in transaction") and age > 5.0:
                    soak.fail(f"backend {pid} idle in transaction for {age:.1f}s")
            samples.append(
                (now - started, _rss_mb(), len(backends), len(asyncio.all_tasks()))
            )
            elapsed = now - started
            print(
                f"[soak {kind}] {elapsed:6.0f}s issued={issued} inflight={len(tasks)} "
                f"rss={samples[-1][1]:.0f}MB backends={len(backends)} "
                f"pool={len(orm._pool._all)} kills={soak.kills} "
                f"failures={len(soak.failures)} shed={soak.shed}",
                flush=True,
            )
        await asyncio.sleep(0.004)

    # stop the load: everything in flight finishes (or fails promptly)
    stop.set()
    if tasks:
        _, pending = await asyncio.wait(tasks, timeout=GUARD + 5)
        for task in pending:
            soak.fail("a task was still running 35 s after the load stopped")
            task.cancel()
    if killer is not None:
        killer.join(10)
    await asyncio.sleep(0.5)

    return soak, samples, backend_max, issued


def _window(samples, low, high):
    values = [rss for t, rss, *_ in samples if low <= t < high]
    return sum(values) / len(values) if values else float("nan")


@pytest.mark.parametrize("kind", LOOPS)
def test_soak(kind, dsn, schema):
    if kind == "uvloop":
        pytest.importorskip("uvloop")
    _truncate(dsn)
    summary = {}

    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=POOL)
        orm = Orm(engine)
        rss_start = _rss_mb()
        try:
            soak, samples, backend_max, issued = await _drive(orm, dsn, kind)

            # nothing may be left behind when the load has stopped
            tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            if tasks:
                soak.fail(f"{len(tasks)} tasks left: {tasks[:3]!r}")
            if orm._flights or orm._queue or orm._scheduled or orm._active:
                soak.fail(
                    f"facade state left: flights={len(orm._flights)} queue={len(orm._queue)} "
                    f"scheduled={orm._scheduled} active={orm._active}"
                )
            pool = orm._pool
            if pool._sem._value != POOL:
                soak.fail(f"pool slots: {pool._sem._value} of {POOL}")
            if len(pool._idle._queue) != len(pool._all):
                soak.fail(
                    f"pool: {len(pool._idle._queue)} idle of {len(pool._all)} connections"
                )
            gc.collect()
            pending = [
                obj
                for obj in gc.get_objects()
                if isinstance(obj, asyncapi._Reply) and not obj.done()
            ]
            if pending:
                soak.fail(f"{len(pending)} reply futures pending")
            loop_pending = [
                obj
                for obj in gc.get_objects()
                if isinstance(obj, asyncio.Future) and not obj.done()
            ]
            if len(loop_pending) > 2:
                soak.fail(f"{len(loop_pending)} futures pending: {loop_pending[:3]!r}")
            backends = await asyncio.get_running_loop().run_in_executor(
                None, _backends, dsn
            )
            if len(backends) > POOL:
                soak.fail(f"{len(backends)} backends for a pool of {POOL}")
            if any(
                state and state.startswith("idle in transaction")
                for _, state, _ in backends
            ):
                soak.fail(f"idle in transaction at the end: {backends}")
            if backend_max > POOL + 2:
                soak.fail(f"up to {backend_max} backends for a pool of {POOL}")
            await asyncio.get_running_loop().run_in_executor(None, soak.verify_final)

            total = SECONDS
            early = _window(samples, total * 0.2, total * 0.4)
            late = _window(samples, total * 0.8, total + 1)
            growth = late - early if samples else 0.0
            if growth > RSS_MB:
                soak.fail(
                    f"resident memory grew {growth:.1f} MB (second fifth {early:.1f} MB, "
                    f"last fifth {late:.1f} MB)"
                )
            summary.update(
                loop=kind,
                seconds=SECONDS,
                rate=RATE,
                issued=issued,
                shed=soak.shed,
                completed=sum(
                    n for name, n in soak.counts.items() if name.startswith("op_")
                ),
                per_op={k: v for k, v in sorted(soak.counts.items())},
                kills=soak.kills,
                unknown_outcome_lanes=soak.unknown_outcomes,
                lanes_used=soak.next_lane - 1,
                rss_start_mb=round(rss_start, 1),
                rss_end_mb=round(_rss_mb(), 1),
                rss_early_window_mb=round(early, 1),
                rss_late_window_mb=round(late, 1),
                backends_max=backend_max,
                pool_size=POOL,
                pool_connections_end=len(pool._all),
                failures=soak.failures,
            )
        finally:
            await orm.close()
            await engine.dispose()

    if kind == "uvloop":
        import uvloop

        uvloop.run(main())
    else:
        asyncio.run(main())
    print("SOAK SUMMARY " + json.dumps(summary, default=str), flush=True)
    if REPORT:
        with open(REPORT, "a") as f:
            f.write(json.dumps(summary, default=str) + "\n")
    assert not summary["failures"], "\n".join(summary["failures"][:20])
