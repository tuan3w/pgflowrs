"""Generate the frozen conformance corpus (dev + held).

Run once at setup; the output is frozen (eval_files covers oracle/corpus). The
scenarios are deterministic by construction: fixed data, no RNG, no clock.

Corpus design (a generic relational model: Site, Area, Camera, App, AppCamera):
  - tables: sites (self-FK parent/children), areas, cameras, apps, app_cameras
  - type vocabulary: uuid, varchar, text, int, bool, float, timestamptz,
    timestamp, date, time, jsonb, json, array_text, enum-as-varchar
    (NUMERIC is a documented Phase-2 gap: no postgres-types feature yet)
  - ops: select (columns/where/order_by/limit/offset/eager), count, insert,
    update, delete
  - error scenarios: unique violation, FK violation, not-null violation
  - dev and held differ in shape (the skill's held-out rule): held uses
    different table sets, relationship shapes and row counts.

Each scenario gets unique table names (prefixed with the scenario id) so
concurrent metric runs can never collide on DDL.
"""

from __future__ import annotations

import json
import pathlib

HERE = pathlib.Path(__file__).parent

# ---------------------------------------------------------------------------
# schema builders
# ---------------------------------------------------------------------------


def _col(name, typ, **kw):
    c = {"name": name, "type": typ}
    c.update(kw)
    return c


def sites_table(p):
    return {
        "name": f"{p}_sites",
        "columns": [
            _col("id", "uuid", pk=True),
            _col("name", "varchar", length=128, nullable=False),
            _col("slug", "varchar", length=64, unique=True, nullable=False),
            _col("description", "text", nullable=True),
            _col("status", "varchar", length=16, nullable=False),
            _col("settings", "json", nullable=True),
            _col("data_retention", "json", nullable=True),
            _col("counting_window_seconds", "int", nullable=True),
            _col(
                "parent_id",
                "uuid",
                fk={"table": f"{p}_sites", "column": "id"},
                nullable=True,
            ),
            _col("latitude", "float", nullable=True),
            _col("longitude", "float", nullable=True),
            _col("face_index_rebuilt_at", "timestamptz", nullable=True),
            _col("created_at", "timestamptz", nullable=False),
            _col("modified_at", "timestamptz", nullable=True),
            _col("deleted_at", "timestamptz", nullable=True),
        ],
        "relationships": [
            {
                "name": "parent",
                "target": f"{p}_sites",
                "uselist": False,
                "back_populates": "children",
                "remote_side": "id",
            },
            {"name": "children", "target": f"{p}_sites", "back_populates": "parent"},
            {"name": "cameras", "target": f"{p}_cameras", "back_populates": "site"},
        ],
    }


def areas_table(p):
    return {
        "name": f"{p}_areas",
        "columns": [
            _col("id", "uuid", pk=True),
            _col("name", "varchar", length=128, nullable=False),
            _col(
                "site_id",
                "uuid",
                fk={"table": f"{p}_sites", "column": "id"},
                nullable=True,
            ),
            _col("created_at", "timestamptz", nullable=False),
        ],
        "relationships": [
            {
                "name": "site",
                "target": f"{p}_sites",
                "uselist": False,
                "back_populates": None,
            },
            {"name": "cameras", "target": f"{p}_cameras", "back_populates": "area"},
        ],
    }


def cameras_table(p):
    return {
        "name": f"{p}_cameras",
        "columns": [
            _col("id", "uuid", pk=True),
            _col("name", "varchar", length=128, nullable=False),
            _col("status", "varchar", length=16, nullable=False),
            _col(
                "site_id",
                "uuid",
                fk={"table": f"{p}_sites", "column": "id"},
                nullable=True,
            ),
            _col(
                "area_id",
                "uuid",
                fk={"table": f"{p}_areas", "column": "id"},
                nullable=True,
            ),
            _col("latitude", "float", nullable=True),
            _col("longitude", "float", nullable=True),
            _col("plugins", "jsonb", nullable=False),
            _col("attrs", "json", nullable=True),
            _col("tags", "array_text", nullable=True),
            _col("last_error", "text", nullable=True),
            _col("worker_instance_id", "varchar", length=64, nullable=True),
            _col("worker_assignment_generation", "int", nullable=False),
            _col("is_active", "bool", nullable=False),
            _col("installed_on", "date", nullable=True),
            _col("boot_time", "time", nullable=True),
            _col("last_seen", "timestamp", nullable=True),
            _col("created_at", "timestamptz", nullable=False),
            _col("modified_at", "timestamptz", nullable=True),
            _col("deleted_at", "timestamptz", nullable=True),
        ],
        "relationships": [
            {
                "name": "site",
                "target": f"{p}_sites",
                "uselist": False,
                "back_populates": "cameras",
            },
            {
                "name": "area",
                "target": f"{p}_areas",
                "uselist": False,
                "back_populates": "cameras",
            },
            {
                "name": "app_cameras",
                "target": f"{p}_app_cameras",
                "back_populates": "camera",
            },
        ],
    }


def apps_table(p):
    return {
        "name": f"{p}_apps",
        "columns": [
            _col("id", "uuid", pk=True),
            _col("name", "varchar", length=128, nullable=False),
            _col("slug", "varchar", length=64, unique=True, nullable=False),
            _col("created_at", "timestamptz", nullable=False),
        ],
        "relationships": [
            {
                "name": "app_cameras",
                "target": f"{p}_app_cameras",
                "back_populates": "app",
            },
        ],
    }


def app_cameras_table(p):
    return {
        "name": f"{p}_app_cameras",
        "columns": [
            _col("id", "uuid", pk=True),
            _col(
                "app_id",
                "uuid",
                fk={"table": f"{p}_apps", "column": "id"},
                nullable=False,
            ),
            _col(
                "camera_id",
                "uuid",
                fk={"table": f"{p}_cameras", "column": "id"},
                nullable=False,
            ),
            _col("created_at", "timestamptz", nullable=False),
        ],
        "relationships": [
            {
                "name": "app",
                "target": f"{p}_apps",
                "uselist": False,
                "back_populates": "app_cameras",
            },
            {
                "name": "camera",
                "target": f"{p}_cameras",
                "uselist": False,
                "back_populates": "app_cameras",
            },
        ],
    }


def full_schema(p):
    return {
        "tables": [
            sites_table(p),
            areas_table(p),
            cameras_table(p),
            apps_table(p),
            app_cameras_table(p),
        ]
    }


def minimal_schema(p):
    """A simpler shape for held: one table, no relationships."""
    return {
        "tables": [
            {
                "name": f"{p}_devices",
                "columns": [
                    _col("id", "uuid", pk=True),
                    _col("name", "varchar", length=64, nullable=False),
                    _col("kind", "varchar", length=16, nullable=False),
                    _col("firmware", "varchar", length=32, nullable=True),
                    _col("online", "bool", nullable=False),
                    _col("battery", "int", nullable=True),
                    _col("rssi", "float", nullable=True),
                    _col("config", "jsonb", nullable=False),
                    _col("meta", "json", nullable=True),
                    _col("tags", "array_text", nullable=True),
                    _col("last_ping", "timestamptz", nullable=True),
                    _col("installed_on", "date", nullable=True),
                    _col("created_at", "timestamptz", nullable=False),
                ],
                "relationships": [],
            }
        ]
    }


# ---------------------------------------------------------------------------
# fixed seed data (deterministic; no RNG)
# ---------------------------------------------------------------------------

UUID = {
    "site_a": "11111111-1111-1111-1111-111111111111",
    "site_b": "22222222-2222-2222-2222-222222222222",
    "site_c": "33333333-3333-3333-3333-333333333333",
    "area_a": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
    "area_b": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
    "cam_a": "cccccccc-cccc-cccc-cccc-cccccccccccc",
    "cam_b": "dddddddd-dddd-dddd-dddd-dddddddddddd",
    "cam_c": "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee",
    "cam_d": "ffffffff-ffff-ffff-ffff-ffffffffffff",
    "app_a": "99999999-9999-9999-9999-999999999999",
    "app_b": "88888888-8888-8888-8888-888888888888",
    "ac_a": "77777777-7777-7777-7777-777777777777",
    "ac_b": "66666666-6666-6666-6666-666666666666",
}

DT = {
    "created": "2026-01-15T08:30:00+00:00",
    "modified": "2026-06-20T14:45:12.500000+00:00",
    "rebuilt": "2026-03-01T00:00:00+00:00",
    "naive": "2026-02-10T09:15:30",
    "offset": "2026-05-05T12:00:00+05:30",
    "zero_micro": "2026-04-04T04:04:04+00:00",
}


def site_rows(p):
    return {
        f"{p}_sites": [
            {
                "id": UUID["site_a"],
                "name": "Site Alpha",
                "slug": "alpha",
                "description": "main campus",
                "status": "active",
                "settings": {"timezone": "Asia/Ho_Chi_Minh", "retention_days": 30},
                "data_retention": None,
                "counting_window_seconds": 300,
                "parent_id": None,
                "latitude": 10.7769,
                "longitude": 106.7009,
                "face_index_rebuilt_at": DT["rebuilt"],
                "created_at": DT["created"],
                "modified_at": DT["modified"],
                "deleted_at": None,
            },
            {
                "id": UUID["site_b"],
                "name": "Site Beta",
                "slug": "beta",
                "description": None,
                "status": "active",
                "settings": None,
                "data_retention": {"days": 7},
                "counting_window_seconds": None,
                "parent_id": UUID["site_a"],
                "latitude": None,
                "longitude": None,
                "face_index_rebuilt_at": None,
                "created_at": DT["created"],
                "modified_at": None,
                "deleted_at": None,
            },
            {
                "id": UUID["site_c"],
                "name": "Site Gamma",
                "slug": "gamma",
                "description": "decommissioned",
                "status": "archived",
                "settings": {},
                "data_retention": None,
                "counting_window_seconds": 60,
                "parent_id": UUID["site_a"],
                "latitude": -33.8688,
                "longitude": 151.2093,
                "face_index_rebuilt_at": None,
                "created_at": DT["naive"],
                "modified_at": DT["offset"],
                "deleted_at": DT["zero_micro"],
            },
        ]
    }


def area_rows(p):
    return {
        f"{p}_areas": [
            {
                "id": UUID["area_a"],
                "name": "Gate 1",
                "site_id": UUID["site_a"],
                "created_at": DT["created"],
            },
            {
                "id": UUID["area_b"],
                "name": "Warehouse",
                "site_id": UUID["site_b"],
                "created_at": DT["created"],
            },
        ]
    }


def camera_rows(p):
    return {
        f"{p}_cameras": [
            {
                "id": UUID["cam_a"],
                "name": "Cam A",
                "status": "online",
                "site_id": UUID["site_a"],
                "area_id": UUID["area_a"],
                "latitude": 10.7769,
                "longitude": 106.7009,
                "plugins": [
                    {"name": "motion", "enabled": True},
                    {"name": "lpr", "enabled": False},
                ],
                "attrs": {"zone": "entrance", "sensitivity": 0.8},
                "tags": ["entrance", "outdoor"],
                "last_error": None,
                "worker_instance_id": None,
                "worker_assignment_generation": 0,
                "is_active": True,
                "installed_on": "2025-11-02",
                "boot_time": "06:15:00",
                "last_seen": DT["naive"],
                "created_at": DT["created"],
                "modified_at": DT["modified"],
                "deleted_at": None,
            },
            {
                "id": UUID["cam_b"],
                "name": "Cam B",
                "status": "offline",
                "site_id": UUID["site_a"],
                "area_id": UUID["area_b"],
                "latitude": None,
                "longitude": None,
                "plugins": [],
                "attrs": None,
                "tags": None,
                "last_error": "timeout",
                "worker_instance_id": "w-1",
                "worker_assignment_generation": 3,
                "is_active": False,
                "installed_on": None,
                "boot_time": None,
                "last_seen": None,
                "created_at": DT["created"],
                "modified_at": None,
                "deleted_at": None,
            },
            {
                "id": UUID["cam_c"],
                "name": "Cam C",
                "status": "processing",
                "site_id": UUID["site_b"],
                "area_id": None,
                "latitude": -33.8688,
                "longitude": 151.2093,
                "plugins": [{"name": "face", "threshold": 0.92}],
                "attrs": {"zone": "floor-2"},
                "tags": ["indoor"],
                "last_error": None,
                "worker_instance_id": None,
                "worker_assignment_generation": 0,
                "is_active": True,
                "installed_on": "2026-01-20",
                "boot_time": "23:59:59",
                "last_seen": DT["offset"],
                "created_at": DT["created"],
                "modified_at": DT["modified"],
                "deleted_at": None,
            },
        ]
    }


def app_rows(p):
    return {
        f"{p}_apps": [
            {
                "id": UUID["app_a"],
                "name": "Sentinel",
                "slug": "sentinel",
                "created_at": DT["created"],
            },
            {
                "id": UUID["app_b"],
                "name": "Guardian",
                "slug": "guardian",
                "created_at": DT["created"],
            },
        ]
    }


def app_camera_rows(p):
    return {
        f"{p}_app_cameras": [
            {
                "id": UUID["ac_a"],
                "app_id": UUID["app_a"],
                "camera_id": UUID["cam_a"],
                "created_at": DT["created"],
            },
            {
                "id": UUID["ac_b"],
                "app_id": UUID["app_a"],
                "camera_id": UUID["cam_b"],
                "created_at": DT["created"],
            },
        ]
    }


def seed_all(p):
    s = {}
    s.update(site_rows(p))
    s.update(area_rows(p))
    s.update(camera_rows(p))
    s.update(app_rows(p))
    s.update(app_camera_rows(p))
    return s


def seed_minimal(p):
    return {
        f"{p}_devices": [
            {
                "id": "12121212-1212-1212-1212-121212121212",
                "name": "Dev One",
                "kind": "sensor",
                "firmware": "1.0.0",
                "online": True,
                "battery": 87,
                "rssi": -45.5,
                "config": {"interval": 5, "batch": True},
                "meta": {"loc": "A"},
                "tags": ["sensor", "roof"],
                "last_ping": DT["created"],
                "installed_on": "2026-02-01",
                "created_at": DT["created"],
            },
            {
                "id": "34343434-3434-3434-3434-343434343434",
                "name": "Dev Two",
                "kind": "camera",
                "firmware": None,
                "online": False,
                "battery": None,
                "rssi": None,
                "config": {},
                "meta": None,
                "tags": None,
                "last_ping": None,
                "installed_on": None,
                "created_at": DT["created"],
            },
        ]
    }


# ---------------------------------------------------------------------------
# scenario builders
# ---------------------------------------------------------------------------


def sc(sid, schema, seed, ops):
    return {"scenario_id": sid, "schema": schema, "seed": seed, "ops": ops}


def build_scenarios(split):
    """Return a list of scenario dicts for the split."""
    out = []
    if split == "dev":
        p = "dev"
        schema = full_schema(p)
        seed = seed_all(p)
        cam = f"{p}_cameras"
        site = f"{p}_sites"
        area = f"{p}_areas"
        app = f"{p}_apps"

        # --- basic selects (skeleton-passable: no float columns selected) ---
        out.append(
            sc(
                "dev_001_select_all",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name", "slug", "status"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_002_select_where",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name", "status"],
                        "where": [{"column": "status", "op": "=", "value": "active"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_003_count",
                schema,
                seed,
                [
                    {"op": "count", "table": cam},
                    {
                        "op": "count",
                        "table": site,
                        "where": [{"column": "status", "op": "=", "value": "active"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_004_order_limit",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name", "status"],
                        "order_by": [{"column": "name", "dir": "desc"}],
                        "limit": 2,
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_005_offset",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name"],
                        "order_by": [{"column": "id", "dir": "asc"}],
                        "limit": 2,
                        "offset": 1,
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_006_multi_where",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name", "site_id"],
                        "where": [
                            {
                                "column": "status",
                                "op": "in",
                                "value": ["online", "processing"],
                            },
                            {"column": "is_active", "op": "=", "value": True},
                        ],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_007_null_filters",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name", "last_error"],
                        "where": [{"column": "last_error", "op": "is_null"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name", "last_error"],
                        "where": [{"column": "last_error", "op": "not_null"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_008_like",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name"],
                        "where": [{"column": "name", "op": "like", "value": "Site%"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_009_insert_returning",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": area,
                        "rows": [
                            {
                                "id": "deadbeef-dead-dead-dead-deaddeaddead",
                                "name": "Dock",
                                "site_id": UUID["site_b"],
                                "created_at": DT["created"],
                            }
                        ],
                        "returning": ["id", "name", "site_id"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_010_update_returning",
                schema,
                seed,
                [
                    {
                        "op": "update",
                        "table": site,
                        "where": [{"column": "slug", "op": "=", "value": "gamma"}],
                        "values": {"status": "active"},
                        "returning": ["id", "name", "status"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_011_delete",
                schema,
                seed,
                [
                    {
                        "op": "delete",
                        "table": app,
                        "where": [{"column": "slug", "op": "=", "value": "guardian"}],
                    },
                    {"op": "count", "table": app},
                ],
            )
        )

        # --- eager loading (growth target) ---
        out.append(
            sc(
                "dev_020_eager_many_to_one",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name"],
                        "eager": [{"relationship": "site"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_021_eager_one_to_many",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name"],
                        "eager": [{"relationship": "cameras"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_022_eager_nested",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name"],
                        "eager": [
                            {"relationship": "cameras"},
                            {"relationship": "children"},
                        ],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_023_eager_app_camera",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": app,
                        "columns": ["id", "name"],
                        "eager": [{"relationship": "app_cameras"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_024_eager_self_fk",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": ["id", "name", "parent_id"],
                        "eager": [{"relationship": "parent"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )

        # --- type coverage (growth targets: floats, json, arrays, dates) ---
        out.append(
            sc(
                "dev_030_float_cols",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name", "latitude", "longitude"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_031_jsonb_json",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "plugins", "attrs"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_032_array_text",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "tags"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_033_date_time",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "installed_on", "boot_time", "last_seen"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_034_datetime_variants",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": site,
                        "columns": [
                            "id",
                            "created_at",
                            "modified_at",
                            "deleted_at",
                            "face_index_rebuilt_at",
                        ],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_035_all_columns",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": cam,
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )

        # --- error envelopes (growth targets) ---
        out.append(
            sc(
                "dev_040_unique_violation",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": site,
                        "rows": [
                            {
                                "id": "99999999-9999-9999-9999-999999999998",
                                "name": "Dup",
                                "slug": "alpha",
                                "status": "active",
                                "created_at": DT["created"],
                            }
                        ],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_041_fk_violation",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": area,
                        "rows": [
                            {
                                "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaab",
                                "name": "Orphan",
                                "site_id": "12345678-1234-1234-1234-123456789012",
                                "created_at": DT["created"],
                            }
                        ],
                    },
                ],
            )
        )
        out.append(
            sc(
                "dev_042_notnull_violation",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": site,
                        "rows": [
                            {
                                "id": "99999999-9999-9999-9999-999999999997",
                                "slug": "no-name",
                                "status": "active",
                                "created_at": DT["created"],
                            }
                        ],
                    },
                ],
            )
        )

        # --- mixed op sequences ---
        out.append(
            sc(
                "dev_050_mixed",
                schema,
                seed,
                [
                    {"op": "count", "table": cam},
                    {
                        "op": "insert",
                        "table": cam,
                        "rows": [
                            {
                                "id": "55555555-5555-5555-5555-555555555555",
                                "name": "Cam D",
                                "status": "online",
                                "site_id": UUID["site_a"],
                                "area_id": UUID["area_a"],
                                "plugins": [],
                                "worker_assignment_generation": 0,
                                "is_active": True,
                                "created_at": DT["created"],
                            }
                        ],
                        "returning": ["id", "name", "status"],
                    },
                    {
                        "op": "select",
                        "table": cam,
                        "columns": ["id", "name"],
                        "where": [{"column": "name", "op": "=", "value": "Cam D"}],
                    },
                    {
                        "op": "update",
                        "table": cam,
                        "where": [{"column": "name", "op": "=", "value": "Cam D"}],
                        "values": {"status": "offline"},
                        "returning": ["id", "status"],
                    },
                    {
                        "op": "delete",
                        "table": cam,
                        "where": [{"column": "name", "op": "=", "value": "Cam D"}],
                    },
                    {"op": "count", "table": cam},
                ],
            )
        )
    else:
        p = "h01"
        schema = minimal_schema(p)
        seed = seed_minimal(p)
        dev = f"{p}_devices"

        out.append(
            sc(
                "held_001_select_all",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "name", "kind", "online"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_002_where",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "name", "online"],
                        "where": [{"column": "online", "op": "=", "value": True}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_003_count",
                schema,
                seed,
                [
                    {"op": "count", "table": dev},
                ],
            )
        )
        out.append(
            sc(
                "held_004_order",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "name"],
                        "order_by": [{"column": "name", "dir": "desc"}],
                        "limit": 1,
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_005_insert",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": dev,
                        "rows": [
                            {
                                "id": "56565656-5656-5656-5656-565656565656",
                                "name": "Dev Three",
                                "kind": "sensor",
                                "online": True,
                                "config": {},
                                "created_at": DT["created"],
                            }
                        ],
                        "returning": ["id", "name", "kind"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_006_update",
                schema,
                seed,
                [
                    {
                        "op": "update",
                        "table": dev,
                        "where": [{"column": "name", "op": "=", "value": "Dev Two"}],
                        "values": {"online": True},
                        "returning": ["id", "online"],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_007_delete",
                schema,
                seed,
                [
                    {
                        "op": "delete",
                        "table": dev,
                        "where": [{"column": "kind", "op": "=", "value": "camera"}],
                    },
                    {"op": "count", "table": dev},
                ],
            )
        )
        out.append(
            sc(
                "held_010_json_types",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "config", "meta", "tags"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_011_temporal",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "last_ping", "installed_on", "created_at"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_012_float",
                schema,
                seed,
                [
                    {
                        "op": "select",
                        "table": dev,
                        "columns": ["id", "rssi", "battery"],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_013_unique_error",
                schema,
                seed,
                [
                    {
                        "op": "insert",
                        "table": dev,
                        "rows": [
                            {
                                "id": "78787878-7878-7878-7878-787878787878",
                                "name": "Dup",
                                "kind": "sensor",
                                "online": True,
                                "config": {},
                                "created_at": DT["created"],
                            }
                        ],
                    },
                ],
            )
        )
        # a second held shape: different table set (full schema, different ops)
        p2 = "h02"
        schema2 = full_schema(p2)
        seed2 = seed_all(p2)
        cam2 = f"{p2}_cameras"
        site2 = f"{p2}_sites"
        out.append(
            sc(
                "held_020_eager",
                schema2,
                seed2,
                [
                    {
                        "op": "select",
                        "table": cam2,
                        "columns": ["id", "name"],
                        "eager": [{"relationship": "site"}, {"relationship": "area"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_021_nulls",
                schema2,
                seed2,
                [
                    {
                        "op": "select",
                        "table": cam2,
                        "columns": ["id", "latitude", "longitude", "last_error"],
                        "where": [{"column": "latitude", "op": "is_null"}],
                    },
                ],
            )
        )
        out.append(
            sc(
                "held_022_mixed",
                schema2,
                seed2,
                [
                    {"op": "count", "table": site2},
                    {
                        "op": "select",
                        "table": site2,
                        "columns": ["id", "name"],
                        "where": [{"column": "parent_id", "op": "not_null"}],
                        "order_by": [{"column": "name", "dir": "asc"}],
                    },
                ],
            )
        )
    return out


def main():
    for split in ("dev", "held"):
        scenarios = build_scenarios(split)
        outdir = HERE / "corpus" / split
        outdir.mkdir(parents=True, exist_ok=True)
        for s in scenarios:
            (outdir / f"{s['scenario_id']}.json").write_text(
                json.dumps(s, indent=2) + "\n"
            )
        print(f"{split}: {len(scenarios)} scenarios -> {outdir}")


if __name__ == "__main__":
    main()
