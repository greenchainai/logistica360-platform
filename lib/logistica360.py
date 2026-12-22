"""LOGISTICA360 2.0: local reference and compatibility entry points.

Fabric execution is delegated to the distributed engine in fabric_pipeline.
Use a new DEV Lakehouse/database when migrating from v1.
"""

import csv, io, json, hashlib, re, time, uuid, sqlite3, urllib.request, urllib.error
from datetime import datetime, timezone
from pathlib import Path
from decimal import Decimal, InvalidOperation

ENTITIES = ["clients", "carriers", "orders", "order_lines", "shipments", "incidents"]
KEYS = {
    "clients": ["client_id"],
    "carriers": ["carrier_id"],
    "orders": ["order_id"],
    "order_lines": ["order_id", "line_number"],
    "shipments": ["shipment_id"],
    "incidents": ["incident_id"],
}
INTS = {"line_number", "quantity", "distance_km"}
NUMS = {"unit_price", "discount_pct", "unit_weight_kg", "weight_kg", "shipping_cost"}
DATES = {"registration_date", "order_date", "requested_delivery_date"}
TIMES = {
    "created_at",
    "updated_at",
    "dispatch_at",
    "planned_delivery_at",
    "actual_delivery_at",
    "incident_at",
    "resolved_at",
}
BOOLS = {"is_active"}
PARENTS = {
    "orders": [("client_id", "clients", "client_id")],
    "order_lines": [("order_id", "orders", "order_id")],
    "shipments": [
        ("order_id", "orders", "order_id"),
        ("carrier_id", "carriers", "carrier_id"),
    ],
    "incidents": [("shipment_id", "shipments", "shipment_id")],
}
EXPECTED = {
    "clients": "client_id client_name tax_id client_segment city province postal_code country registration_date is_active created_at updated_at",
    "carriers": "carrier_id carrier_name transport_type service_level country is_active created_at updated_at",
    "orders": "order_id client_id order_date requested_delivery_date order_status sales_channel destination_city destination_province destination_postal_code destination_country currency created_at updated_at",
    "order_lines": "order_id line_number product_code product_description product_category quantity unit_price discount_pct unit_weight_kg created_at updated_at",
    "shipments": "shipment_id order_id carrier_id origin_city origin_province destination_city destination_province dispatch_at planned_delivery_at actual_delivery_at shipment_status distance_km weight_kg shipping_cost created_at updated_at",
    "incidents": "incident_id shipment_id incident_at incident_type severity incident_status description resolved_at created_at updated_at",
}
EXPECTED = {k: v.split() for k, v in EXPECTED.items()}


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(x):
    return hashlib.sha256(
        json.dumps(
            x, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str
        ).encode()
    ).hexdigest()


def content_digest(row):
    return digest(
        {k: v for k, v in row.items() if not k.startswith("_") and k != "updated_at"}
    )


def zero_metrics():
    return dict(
        rows_inserted=0,
        rows_updated=0,
        rows_unchanged=0,
        rows_stale=0,
        rows_deleted=0,
        rows_soft_deleted=0,
        rows_metadata_updated=0,
        delta_version=None,
    )


def classify(old, row, freshness):
    if old is None:
        return "INSERT"
    changed = old.get("_content_hash") != row.get("_content_hash")
    if freshness:
        if row["updated_at"] < old["updated_at"]:
            return "STALE"
        if row["updated_at"] == old["updated_at"]:
            if changed:
                raise RuntimeError("Conflicting equal-timestamp versions")
            return "UNCHANGED"
        return "UPDATE" if changed else "METADATA"
    return "UPDATE" if changed else "UNCHANGED"


from functools import lru_cache


@lru_cache(maxsize=1)
def runtime_code_hash():
    root = Path(__file__).parent
    return digest(
        {
            name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            for name in ["logistica360.py", "fabric_pipeline.py", "incremental.py"]
        }
    )


def checkpoint_fingerprint(cfg):
    fields = [
        "environment",
        "code_version",
        "hash_contract_version",
        "calendar_start",
        "calendar_end",
        "gold_mode",
    ]
    return digest(
        {
            "config": {k: cfg.get(k) for k in fields},
            "runtime_code_hash": runtime_code_hash(),
        }
    )


def key(row, cols):
    return tuple(row.get(c) for c in cols)


class SourceHTTPError(RuntimeError):
    def __init__(self, status):
        self.code = f"GITHUB_HTTP_{status}"
        super().__init__(self.code)


def safe_error(error):
    # Fixed machine-readable codes only. No raw exception URLs, payloads or secrets.
    if isinstance(error, SourceHTTPError):
        return error.code
    codes = {
        "SHA256 mismatch": "TRANSPORT_HASH_MISMATCH",
        "CSV header mismatch": "CSV_HEADER_MISMATCH",
        "Manifest count mismatch": "MANIFEST_COUNT_MISMATCH",
        "Complete Bronze publication required": "INCOMPLETE_BRONZE",
        "Silver layer incomplete": "INCOMPLETE_SILVER",
        "Conflicting equal-timestamp versions": "VERSION_CONFLICT",
        "Immutable Landing collision": "LANDING_COLLISION",
    }
    return codes.get(str(error), type(error).__name__)


def identifier(x):
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", x):
        raise ValueError("Invalid SQL identifier")
    return x


def normalize(entity, raw):
    row = {}
    errors = []
    for c in EXPECTED[entity]:
        v = raw.get(c)
        v = v.strip() if isinstance(v, str) else v
        if v == "":
            v = None
        try:
            if v is not None:
                if c in INTS:
                    v = int(v)
                elif c in NUMS:
                    dec = Decimal(str(v))
                    if not dec.is_finite():
                        raise ValueError()
                    v = float(dec)
                elif c in BOOLS:
                    if str(v).lower() not in ["true", "false", "1", "0"]:
                        raise ValueError()
                    v = str(v).lower() in ["true", "1"]
                elif c in DATES:
                    v = datetime.strptime(v, "%Y-%m-%d").date().isoformat()
                elif c in TIMES:
                    dt = datetime.fromisoformat(v)
                    if dt.tzinfo is not None:
                        raise ValueError("Source contract requires Madrid naive time")
                    v = dt.isoformat(timespec="seconds")
                elif c.endswith("city") or c.endswith("province"):
                    v = v.title()
                elif c in [
                    "country",
                    "destination_country",
                    "currency",
                    "order_status",
                    "shipment_status",
                    "incident_status",
                    "severity",
                    "service_level",
                    "transport_type",
                    "sales_channel",
                    "incident_type",
                    "client_segment",
                ]:
                    v = v.upper()
        except (ValueError, TypeError, InvalidOperation, OverflowError):
            errors.append("INVALID_TYPE:" + c)
            v = None
        row[c] = v
    for c in KEYS[entity] + ["created_at", "updated_at"]:
        if row.get(c) is None:
            errors.append("REQUIRED:" + c)
    if (
        row.get("created_at")
        and row.get("updated_at")
        and row["updated_at"] < row["created_at"]
    ):
        errors.append("UPDATED_BEFORE_CREATED")
    for c in [
        "quantity",
        "unit_price",
        "unit_weight_kg",
        "distance_km",
        "weight_kg",
        "shipping_cost",
    ]:
        if c in row and (
            row[c] is None or row[c] < 0 or (c == "quantity" and row[c] == 0)
        ):
            errors.append("INVALID_RANGE:" + c)
    if "discount_pct" in row and (
        row["discount_pct"] is None or not 0 <= row["discount_pct"] <= 100
    ):
        errors.append("INVALID_RANGE:discount_pct")
    if entity == "order_lines" and (
        row["line_number"] is None or row["line_number"] < 1 or not row["product_code"]
    ):
        errors.append("INVALID_LINE")
    if entity == "shipments":
        if not row["planned_delivery_at"]:
            errors.append("MISSING_PLANNED_DELIVERY")
        if row["actual_delivery_at"] and (
            not row["dispatch_at"] or row["actual_delivery_at"] < row["dispatch_at"]
        ):
            errors.append("DELIVERY_BEFORE_DISPATCH")
        if row["shipment_status"] == "DELIVERED" and not row["actual_delivery_at"]:
            errors.append("DELIVERED_WITHOUT_DATE")
    if (
        entity == "incidents"
        and row["resolved_at"]
        and row["incident_at"]
        and row["resolved_at"] < row["incident_at"]
    ):
        errors.append("RESOLVED_BEFORE_INCIDENT")
    return row, sorted(set(errors))


class LocalSource:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.revision = "local"

    def read(self, path):
        p = (self.root / path).resolve()
        if not p.is_relative_to(self.root):
            raise ValueError("Path outside source")
        if p.stat().st_size > 25 * 1024 * 1024:
            raise RuntimeError("Local file exceeds the 25MiB transport limit")
        return p.read_bytes()


class GitHubSource:
    """A fresh token is obtained on each Engine construction; never logged."""

    def __init__(self, cfg):
        import notebookutils

        token = notebookutils.credentials.getSecret(
            cfg["key_vault_url"], cfg["github_secret_name"]
        )
        self.owner = cfg["github_owner"]
        self.repo = cfg["github_repo"]
        self._token = token
        from urllib.parse import quote

        self._quote = quote
        commit = json.loads(
            self._get("commits/" + quote(cfg.get("github_ref", "main"), safe=""))
        )
        self.revision = commit["sha"]

    def _get(self, suffix, raw=False):
        url = (
            "https://api.github.com/repos/"
            + self._quote(self.owner, safe="")
            + "/"
            + self._quote(self.repo, safe="")
            + "/"
            + suffix
        )
        headers = {
            "Authorization": "Bearer " + self._token,
            "Accept": (
                "application/vnd.github.raw+json"
                if raw
                else "application/vnd.github+json"
            ),
            "X-GitHub-Api-Version": "2026-03-10",
            "User-Agent": "LOGISTICA360-book",
        }
        for attempt in range(4):
            try:
                with urllib.request.urlopen(
                    urllib.request.Request(url, headers=headers), timeout=60
                ) as r:
                    data = r.read(25 * 1024 * 1024 + 1)
                    if len(data) > 25 * 1024 * 1024:
                        raise RuntimeError("File exceeds 25MiB teaching limit")
                    return data
            except urllib.error.HTTPError as e:
                retry_after = e.headers.get("Retry-After") if e.headers else None
                transient = e.code in [429, 500, 502, 503, 504] or (
                    e.code == 403 and retry_after is not None
                )
                if not transient or attempt == 3:
                    raise SourceHTTPError(e.code) from None
                wait = min(2**attempt, 8)
                if retry_after is not None:
                    try:
                        wait = max(wait, float(retry_after))
                    except ValueError:
                        raise SourceHTTPError(e.code) from None
                if wait > 30:
                    raise SourceHTTPError(e.code) from None
                time.sleep(wait)
            except (urllib.error.URLError, TimeoutError):
                if attempt == 3:
                    raise RuntimeError("GitHub connection failed") from None
                time.sleep(min(2**attempt, 8))

    def read(self, path):
        if ".." in Path(path).parts or path.startswith("/"):
            raise ValueError("Unsafe repository path")
        return self._get(
            "contents/" + self._quote(path, safe="/") + "?ref=" + self.revision, True
        )


class SQLiteStore:
    """Simulator. SQL upserts are NOT proof of Fabric Delta execution."""

    def __init__(self, path, limit=50000):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.limit = limit
        from decimal import ROUND_HALF_UP

        self.db.create_function(
            "line_amount",
            3,
            lambda q, p, d: float(
                (
                    Decimal(str(q)) * Decimal(str(p)) * (1 - Decimal(str(d)) / 100)
                ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            ),
        )

    def name(self, t):
        return identifier(t.replace(".", "_"))

    def exists(self, t):
        return bool(
            self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                [self.name(t)],
            ).fetchone()
        )

    def read(self, t, filters=None):
        if not self.exists(t):
            return []
        sql = "SELECT * FROM " + self.name(t)
        args = []
        if filters:
            sql += " WHERE " + " AND ".join(identifier(c) + "=?" for c in filters)
            args = list(filters.values())
        rows = self.db.execute(sql + " LIMIT " + str(self.limit + 1), args).fetchall()
        if len(rows) > self.limit:
            raise RuntimeError("Driver row limit exceeded")
        return [dict(r) for r in rows]

    def append(self, t, rows, commit=True):
        if not rows:
            return
        cols = list(rows[0])
        name = self.name(t)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS "
            + name
            + " ("
            + ", ".join(identifier(c) for c in cols)
            + ")"
        )
        self.db.executemany(
            "INSERT INTO "
            + name
            + " ("
            + ",".join(cols)
            + ") VALUES ("
            + ",".join("?" for c in cols)
            + ")",
            [[r.get(c) for c in cols] for r in rows],
        )
        if commit:
            self.db.commit()

    def merge(self, t, rows, keys, freshness=False):
        metrics = zero_metrics()
        if not rows:
            return metrics
        existing = {key(r, keys): r for r in self.read(t)}
        if len(existing) != len(self.read(t)):
            raise ValueError("Duplicate target key")
        if any(any(r.get(k) is None for k in keys) for r in rows):
            raise ValueError("Null MERGE key")
        if len({key(r, keys) for r in rows}) != len(rows):
            raise ValueError("Duplicate MERGE source key")
        # Classify all rows before any mutation; a late conflict cannot partially apply a batch.
        actions = [
            (
                r,
                existing.get(key(r, keys)),
                classify(existing.get(key(r, keys)), r, freshness),
            )
            for r in rows
        ]
        cols = list(rows[0])
        name = self.name(t)
        for c in cols:
            identifier(c)
        try:
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS " + name + " (" + ", ".join(cols) + ")"
            )
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS "
                + name
                + "_business_key ON "
                + name
                + " ("
                + ",".join(keys)
                + ")"
            )
            writes = []
            for r, old, action in actions:
                if action == "INSERT":
                    metrics["rows_inserted"] += 1
                    writes.append(r)
                elif action == "UPDATE":
                    metrics["rows_updated"] += 1
                    writes.append(r)
                    if "is_active" in r and old["is_active"] and not r["is_active"]:
                        metrics["rows_soft_deleted"] += 1
                elif action == "METADATA":
                    metrics["rows_unchanged"] += 1
                    metrics["rows_metadata_updated"] += 1
                    writes.append(
                        {
                            **old,
                            **{
                                c: v
                                for c, v in r.items()
                                if c == "updated_at" or c.startswith("_")
                            },
                        }
                    )
                elif action == "STALE":
                    metrics["rows_stale"] += 1
                else:
                    metrics["rows_unchanged"] += 1
            update = ",".join(c + "=excluded." + c for c in cols if c not in keys)
            clause = "DO UPDATE SET " + update if update else "DO NOTHING"
            self.db.executemany(
                "INSERT INTO "
                + name
                + " ("
                + ",".join(cols)
                + ") VALUES ("
                + ",".join("?" for c in cols)
                + ") ON CONFLICT ("
                + ",".join(keys)
                + ") "
                + clause,
                [[r.get(c) for c in cols] for r in writes],
            )
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return metrics

    def count(self, t, filters=None):
        if not self.exists(t):
            return 0
        where = (
            " WHERE " + " AND ".join(identifier(c) + "=?" for c in filters)
            if filters
            else ""
        )
        return self.db.execute(
            "SELECT COUNT(*) FROM " + self.name(t) + where,
            list((filters or {}).values()),
        ).fetchone()[0]

    def scoped_sql(self, query, keys, rows):
        if not rows:
            return []
        columns = [identifier(c) for c in keys]
        temp = "_scope_" + uuid.uuid4().hex
        self.db.execute(
            "CREATE TEMP TABLE "
            + temp
            + " ("
            + ",".join(columns)
            + ", PRIMARY KEY ("
            + ",".join(columns)
            + "))"
        )
        try:
            self.db.executemany(
                "INSERT OR IGNORE INTO "
                + temp
                + " VALUES ("
                + ",".join("?" for _ in columns)
                + ")",
                [[r[c] for c in columns] for r in rows],
            )
            join = " AND ".join("q." + c + "=k." + c for c in columns)
            result = self.sql(
                "SELECT q.* FROM (" + query + ") q JOIN " + temp + " k ON " + join
            )
            return result
        finally:
            self.db.execute("DROP TABLE " + temp)

    def close(self):
        self.db.close()

    def sql(self, query):
        query = re.sub(
            r"\b(bronze|silver|gold|control)\.([a-z_]+)",
            lambda m: m[1] + "_" + m[2],
            query,
        )
        rs = self.db.execute(query).fetchmany(self.limit + 1)
        if len(rs) > self.limit:
            raise RuntimeError("Driver row limit exceeded")
        return [dict(r) for r in rs]


class DeltaStore:
    def __init__(self, spark, limit=50000):
        self.spark = spark
        self.limit = limit
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        for s in ["bronze", "silver", "gold", "control"]:
            spark.sql("CREATE SCHEMA IF NOT EXISTS " + s)

    def exists(self, t):
        return self.spark.catalog.tableExists(t)

    def read(self, t, filters=None):
        from pyspark.sql import functions as F

        if not self.exists(t):
            return []
        df = self.spark.table(t)
        for c, v in (filters or {}).items():
            df = df.where(F.col(c) == F.lit(v))
        for c in df.columns:
            if c in DATES:
                df = df.withColumn(c, F.date_format(F.col(c), "yyyy-MM-dd"))
            elif c in TIMES:
                df = df.withColumn(c, F.date_format(F.col(c), "yyyy-MM-dd'T'HH:mm:ss"))
        rs = df.limit(self.limit + 1).collect()
        if len(rs) > self.limit:
            raise RuntimeError(
                "Driver row limit exceeded; use distributed implementation"
            )
        return [r.asDict() for r in rs]

    def frame(self, rows):
        from pyspark.sql import types as T

        cols = list(rows[0])
        fields = []
        for c in cols:
            v = next((r[c] for r in rows if r.get(c) is not None), None)
            typ = (
                T.BooleanType()
                if isinstance(v, bool)
                else (
                    T.LongType()
                    if isinstance(v, int)
                    else T.DoubleType() if isinstance(v, float) else T.StringType()
                )
            )
            # Avoid unstable schema on empty/null-only audit counters.
            if (
                c.startswith("rows_")
                or c in INTS
                or c
                in [
                    "delta_version",
                    "row_number",
                    "row_count",
                    "date_key",
                    "year",
                    "month",
                    "day",
                    "weekday",
                    "is_late",
                ]
                or c.endswith("_date_key")
            ):
                typ = T.LongType()
            elif c in NUMS or c in ["line_amount", "total_weight_kg"]:
                typ = T.DoubleType()
            elif c in BOOLS:
                typ = T.BooleanType()
            fields.append(T.StructField(c, typ, True))
        df = self.spark.createDataFrame(rows, T.StructType(fields))
        from pyspark.sql import functions as F

        for c in cols:
            if c in DATES:
                df = df.withColumn(c, F.to_date(F.col(c), "yyyy-MM-dd"))
            elif c in TIMES:
                df = df.withColumn(c, F.to_timestamp(F.col(c), "yyyy-MM-dd'T'HH:mm:ss"))
        return df

    def append(self, t, rows):
        if rows:
            self.frame(rows).write.format("delta").mode("append").saveAsTable(t)

    def merge(self, t, rows, keys, freshness=False):
        if not rows:
            return zero_metrics()
        from fabric_pipeline import merge_delta

        return merge_delta(self.spark, t, self.frame(rows), keys, freshness)

    def count(self, t, filters=None):
        from pyspark.sql import functions as F

        if not self.exists(t):
            return 0
        df = self.spark.table(t)
        for c, v in (filters or {}).items():
            df = df.where(F.col(c) == F.lit(v))
        return df.count()

    def close(self):
        pass

    def sql(self, query):
        from pyspark.sql import functions as F

        df = self.spark.sql(query)
        for c in df.columns:
            if c in DATES:
                df = df.withColumn(c, F.date_format(F.col(c), "yyyy-MM-dd"))
            elif c in TIMES:
                df = df.withColumn(c, F.date_format(F.col(c), "yyyy-MM-dd'T'HH:mm:ss"))
        rows = df.limit(self.limit + 1).collect()
        if len(rows) > self.limit:
            raise RuntimeError("Driver row limit exceeded")
        return [r.asDict() for r in rows]


CONTROL_SCHEMAS = {
    "data_health": {
        "health_id": "STRING",
        "run_id": "STRING",
        "batch_id": "STRING",
        "layer": "STRING",
        "entity": "STRING",
        "health_status": "STRING",
        "evaluated_at": "STRING",
        "rows_received": "BIGINT",
        "rows_rejected": "BIGINT",
        "rows_target_total": "BIGINT",
        "_content_hash": "STRING",
    },
    "load_audit": {
        "event_id": "STRING",
        "run_id": "STRING",
        "batch_id": "STRING",
        "layer": "STRING",
        "entity": "STRING",
        "source_path": "STRING",
        "status": "STRING",
        "started_at": "STRING",
        "finished_at": "STRING",
        "code_version": "STRING",
        "runtime_code_hash": "STRING",
        "environment": "STRING",
        "config_hash": "STRING",
        "source_revision": "STRING",
        "rows_received": "BIGINT",
        "rows_valid": "BIGINT",
        "rows_written": "BIGINT",
        "rows_inserted": "BIGINT",
        "rows_updated": "BIGINT",
        "rows_deleted": "BIGINT",
        "rows_soft_deleted": "BIGINT",
        "rows_rejected": "BIGINT",
        "rows_deduplicated": "BIGINT",
        "rows_unchanged": "BIGINT",
        "rows_stale": "BIGINT",
        "rows_metadata_updated": "BIGINT",
        "delta_version": "BIGINT",
        "rows_target_total": "BIGINT",
        "error_code": "STRING",
    },
    "file_registry": {
        "registry_id": "STRING",
        "batch_id": "STRING",
        "entity": "STRING",
        "source_path": "STRING",
        "file_sha256": "STRING",
        "source_revision": "STRING",
        "row_count": "BIGINT",
        "_content_hash": "STRING",
    },
    "quality_rejects": {
        "reject_id": "STRING",
        "batch_id": "STRING",
        "entity": "STRING",
        "row_number": "BIGINT",
        "reason": "STRING",
        "payload_json": "STRING",
        "_content_hash": "STRING",
    },
    "watermarks": {
        "checkpoint_id": "STRING",
        "layer": "STRING",
        "entity": "STRING",
        "batch_id": "STRING",
        "max_updated_at": "STRING",
        "code_version": "STRING",
        "runtime_code_hash": "STRING",
        "environment": "STRING",
        "execution_signature": "STRING",
        "completed_at": "STRING",
        "_content_hash": "STRING",
    },
}


def initialize_control(store):
    if isinstance(store, DeltaStore):
        for name, cols in CONTROL_SCHEMAS.items():
            store.spark.sql(
                "CREATE TABLE IF NOT EXISTS control."
                + name
                + " ("
                + ", ".join(k + " " + v for k, v in cols.items())
                + ") USING DELTA"
            )
    else:
        for name, cols in CONTROL_SCHEMAS.items():
            store.db.execute(
                "CREATE TABLE IF NOT EXISTS control_"
                + name
                + " ("
                + ", ".join(cols)
                + ")"
            )
        store.db.commit()


class Engine:
    def __new__(cls, cfg, spark=None):
        if spark is not None:
            from fabric_pipeline import FabricEngine

            return FabricEngine(cfg, spark)
        return super().__new__(cls)

    def __init__(self, cfg, spark=None):
        self.cfg = dict(cfg)
        self._manifest_cache = {}
        self.run_id = str(uuid.uuid4())
        self.limit = cfg.get("max_driver_rows", 50000)
        self.source = (
            LocalSource(cfg["local_source_root"])
            if cfg["source_mode"] == "local"
            else GitHubSource(cfg)
        )
        self.store = (
            DeltaStore(spark, self.limit)
            if spark is not None
            else SQLiteStore(cfg.get("sqlite_path", "logistica360.db"), self.limit)
        )
        initialize_control(self.store)

    def manifest(self, path):
        path = path.rstrip("/")
        if path in self._manifest_cache:
            return self._manifest_cache[path][0:2]
        raw = self.source.read(path + "/manifest.json")
        m = json.loads(raw)
        if m["mode"] not in ["initial_snapshot", "delta_upsert"]:
            raise ValueError("Unsupported source mode")
        if m.get("timezone") != "Europe/Madrid":
            raise ValueError("Unexpected source timezone")
        fs = m["files"]
        if sorted(f["file"] for f in fs) != sorted(e + ".csv" for e in ENTITIES):
            raise ValueError("Manifest must contain six unique entity files")
        for f in fs:
            if (
                type(f["rows"]) is not int
                or f["rows"] < 0
                or not re.fullmatch("[a-f0-9]{64}", f["sha256"])
            ):
                raise ValueError("Invalid manifest entry")
        batch = digest({"path": path, "manifest": m, "revision": self.source.revision})
        self._manifest_cache[path] = (m, batch, raw)
        return m, batch

    def audit(self, layer, entity, batch, path, work):
        started = now()
        base = dict(
            event_id=str(uuid.uuid4()),
            run_id=self.run_id,
            batch_id=batch,
            layer=layer,
            entity=entity,
            source_path=path,
            code_version=self.cfg.get("code_version", "2.0.0"),
            runtime_code_hash=runtime_code_hash(),
            environment=self.cfg.get("environment", "dev"),
            config_hash=digest(self.cfg),
            source_revision=self.source.revision,
            status="RUNNING",
            started_at=started,
            finished_at=None,
            **{k: None for k in CONTROL_SCHEMAS["load_audit"] if k.startswith("rows_")},
            error_code=None,
        )
        self.store.append("control.load_audit", [base])
        try:
            result = work()
            base.update(result)
            base.update(
                event_id=str(uuid.uuid4()),
                status=result.get("status", "SUCCESS"),
                finished_at=now(),
            )
            self.store.append("control.load_audit", [base])
            if base["status"] != "SKIPPED":
                health = dict(
                    health_id=digest([layer, entity]),
                    run_id=self.run_id,
                    batch_id=batch,
                    layer=layer,
                    entity=entity,
                    health_status=(
                        "WARNING" if (base["rows_rejected"] or 0) > 0 else "HEALTHY"
                    ),
                    evaluated_at=now(),
                    rows_received=base["rows_received"],
                    rows_rejected=base["rows_rejected"],
                    rows_target_total=base["rows_target_total"],
                )
                health["_content_hash"] = digest(health)
                self.store.merge("control.data_health", [health], ["health_id"])
            return result
        except Exception as e:
            base.update(
                event_id=str(uuid.uuid4()),
                status="FAILED",
                finished_at=now(),
                error_code=safe_error(e),
            )
            self.store.append("control.load_audit", [base])
            health = dict(
                health_id=digest([layer, entity]),
                run_id=self.run_id,
                batch_id=batch,
                layer=layer,
                entity=entity,
                health_status="FAILED",
                evaluated_at=now(),
                rows_received=None,
                rows_rejected=None,
                rows_target_total=None,
            )
            health["_content_hash"] = digest(health)
            self.store.merge("control.data_health", [health], ["health_id"])
            raise

    def checkpoint_exists(self, layer, entity, batch):
        return bool(
            self.store.read(
                "control.watermarks",
                {
                    "checkpoint_id": digest(
                        [layer, entity, batch, checkpoint_fingerprint(self.cfg)]
                    )
                },
            )
        )

    def checkpoint(self, layer, entity, batch, maxdate=""):
        row = dict(
            checkpoint_id=digest(
                [layer, entity, batch, checkpoint_fingerprint(self.cfg)]
            ),
            layer=layer,
            entity=entity,
            batch_id=batch,
            max_updated_at=maxdate or "",
            code_version=self.cfg.get("code_version", "2.0.0"),
            runtime_code_hash=runtime_code_hash(),
            environment=self.cfg.get("environment", "dev"),
            execution_signature=checkpoint_fingerprint(self.cfg),
            completed_at=now(),
        )
        row["_content_hash"] = digest(row)
        self.store.merge("control.watermarks", [row], ["checkpoint_id"])

    def bronze(self, entity, path):
        m, batch = self.manifest(path)
        f = next(x for x in m["files"] if x["file"] == entity + ".csv")
        source_path = path + "/" + f["file"]

        def work():
            if self.checkpoint_exists("bronze", entity, batch):
                return dict(status="SKIPPED")
            raw = self.source.read(source_path)
            if hashlib.sha256(raw).hexdigest() != f["sha256"]:
                raise ValueError("SHA256 mismatch")
            reader = csv.DictReader(io.StringIO(raw.decode("utf-8")))
            if reader.fieldnames != EXPECTED[entity]:
                raise ValueError("CSV header mismatch")
            rows = []
            for i, r in enumerate(reader, 1):
                if None in r or any(v is None for v in r.values()):
                    raise ValueError("Malformed CSV row")
                if i > self.limit:
                    raise RuntimeError("File row limit exceeded")
                payload = json.dumps(r, ensure_ascii=False, sort_keys=True)
                rows.append(
                    dict(
                        _row_id=digest([batch, entity, i]),
                        batch_id=batch,
                        row_number=i,
                        source_path=source_path,
                        file_sha256=f["sha256"],
                        source_revision=self.source.revision,
                        ingested_at=now(),
                        payload_json=payload,
                        _content_hash=digest([batch, entity, i, payload]),
                    )
                )
            if len(rows) != f["rows"]:
                raise ValueError("Manifest count mismatch")
            # Preserve byte-for-byte landing file, including malformed/business-invalid records.
            landing = Path(self.cfg.get("landing_root", "landing")) / batch
            landing.mkdir(parents=True, exist_ok=True)
            for dest, payload in [
                (landing / f["file"], raw),
                (landing / "manifest.json", self._manifest_cache[path][2]),
            ]:
                if dest.exists() and dest.read_bytes() != payload:
                    raise ValueError("Immutable Landing collision")
                dest.write_bytes(payload)
            metrics = self.store.merge("bronze." + entity, rows, ["_row_id"])
            reg = dict(
                registry_id=digest([batch, entity]),
                batch_id=batch,
                entity=entity,
                source_path=source_path,
                file_sha256=f["sha256"],
                source_revision=self.source.revision,
                row_count=len(rows),
            )
            reg["_content_hash"] = digest(reg)
            self.store.merge("control.file_registry", [reg], ["registry_id"])
            # Audit SUCCESS is durable before checkpoint to avoid missing audit on partial failures.
            return dict(
                rows_received=len(rows),
                rows_valid=len(rows),
                rows_written=metrics["rows_inserted"]
                + metrics["rows_updated"]
                + metrics["rows_metadata_updated"],
                rows_rejected=0,
                rows_deduplicated=0,
                rows_target_total=self.store.count("bronze." + entity),
                **metrics,
            )

        result = self.audit("bronze", entity, batch, source_path, work)
        if result.get("status") == "SKIPPED":
            return batch
        self.checkpoint("bronze", entity, batch)
        return batch

    def silver(self, entity, path):
        _, batch = self.manifest(path)

        def work():
            if self.checkpoint_exists("silver", entity, batch):
                return dict(status="SKIPPED")
            if not all(self.checkpoint_exists("bronze", e, batch) for e in ENTITIES):
                raise RuntimeError("Complete Bronze publication required")
            incoming = self.store.read("bronze." + entity, {"batch_id": batch})
            valid = []
            rejects = []
            parents = {
                p: {r[pk] for r in self.store.read("silver." + p)}
                for fk, p, pk in PARENTS.get(entity, [])
            }
            for raw in incoming:
                row, errors = normalize(entity, json.loads(raw["payload_json"]))
                for fk, p, pk in PARENTS.get(entity, []):
                    if row.get(fk) not in parents[p]:
                        errors.append("FK_NOT_FOUND:" + fk)
                if errors:
                    rej = dict(
                        reject_id=raw["_row_id"],
                        batch_id=batch,
                        entity=entity,
                        row_number=raw["row_number"],
                        reason="|".join(sorted(set(errors))),
                        payload_json=raw["payload_json"],
                    )
                    rej["_content_hash"] = digest(rej)
                    rejects.append(rej)
                else:
                    row.update(_batch_id=batch, _row_number=raw["row_number"])
                    row["_content_hash"] = content_digest(row)
                    valid.append(row)
            selected = {}
            for row in sorted(valid, key=lambda r: (r["updated_at"], r["_row_number"])):
                k = key(row, KEYS[entity])
                old = selected.get(k)
                if (
                    old
                    and old["updated_at"] == row["updated_at"]
                    and old["_content_hash"] != row["_content_hash"]
                ):
                    raise RuntimeError("Conflicting versions in source batch")
                selected[k] = row
            self.store.merge("control.quality_rejects", rejects, ["reject_id"])
            from incremental import local_plan

            local_plan(self, entity, batch, list(selected.values()))
            metrics = self.store.merge(
                "silver." + entity, list(selected.values()), KEYS[entity], True
            )
            return dict(
                rows_received=len(incoming),
                rows_valid=len(valid),
                rows_rejected=len(rejects),
                rows_deduplicated=len(valid) - len(selected),
                rows_written=metrics["rows_inserted"]
                + metrics["rows_updated"]
                + metrics["rows_metadata_updated"],
                rows_target_total=self.store.count("silver." + entity),
                **metrics,
            )

        result = self.audit("silver", entity, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint(
                "silver",
                entity,
                batch,
                max(
                    (r["updated_at"] for r in self.store.read("silver." + entity)),
                    default="",
                ),
            )
        return batch

    def gold(self, table, path):
        _, batch = self.manifest(path)

        def work():
            if self.checkpoint_exists("gold", table, batch):
                return dict(status="SKIPPED")
            if not all(self.checkpoint_exists("silver", e, batch) for e in ENTITIES):
                raise RuntimeError("Silver layer incomplete")
            manifest, _ = self.manifest(path)
            if (
                self.cfg.get("gold_mode", "incremental") == "incremental"
                and manifest["mode"] != "initial_snapshot"
            ):
                rows = self.build_gold_incremental(table, batch)
            else:
                rows = self.build_gold(table)
            for r in rows:
                for col in [
                    "order_date",
                    "requested_delivery_date",
                    "dispatch_at",
                    "planned_delivery_at",
                    "actual_delivery_at",
                    "incident_at",
                ]:
                    if col in r:
                        r[col.replace("_at", "").replace("_date", "") + "_date_key"] = (
                            int(str(r[col])[:10].replace("-", "")) if r[col] else None
                        )
                r["_content_hash"] = digest(r)
            metrics = self.store.merge("gold." + table, rows, GOLD_KEYS[table])
            return dict(
                rows_received=len(rows),
                rows_valid=len(rows),
                rows_rejected=0,
                rows_deduplicated=0,
                rows_written=metrics["rows_inserted"]
                + metrics["rows_updated"]
                + metrics["rows_metadata_updated"],
                rows_target_total=self.store.count("gold." + table),
                **metrics,
            )

        result = self.audit("gold", table, batch, path, work)
        if result.get("status") != "SKIPPED":
            self.checkpoint("gold", table, batch)

    def build_gold_incremental(self, table, batch):
        from incremental import local_scopes

        if not hasattr(self, "_scope_cache"):
            self._scope_cache = {}
        if batch not in self._scope_cache:
            self._scope_cache[batch] = local_scopes(self, batch)
        scopes = self._scope_cache[batch]
        if table == "dim_date":
            return self.build_gold(table)
        if table == "dim_product":
            rows = self.store.scoped_sql(
                "SELECT * FROM silver.order_lines", ["product_code"], scopes["products"]
            )
            products = {}
            for row in sorted(
                rows, key=lambda x: (x["updated_at"], x["order_id"], x["line_number"])
            ):
                products[row["product_code"]] = {
                    c: row[c]
                    for c in ["product_code", "product_description", "product_category"]
                }
            return list(products.values())
        mapping = {
            "dim_client": ("clients", ["client_id"]),
            "dim_carrier": ("carriers", ["carrier_id"]),
            "fact_order_line": ("order_lines", KEYS["order_lines"]),
            "fact_shipment": ("shipments", ["shipment_id"]),
            "fact_incident": ("incidents", ["incident_id"]),
        }
        entity, keys = mapping[table]
        # Reuse the full constructor's SQL/projection with a scope-aware store view.
        original = self.store

        class ScopedStore:
            def read(inner, t, filters=None):
                if t == "silver." + entity:
                    return original.scoped_sql(
                        "SELECT * FROM " + t, keys, scopes[entity]
                    )
                return original.read(t, filters)

            def sql(inner, query):
                return original.scoped_sql(query, keys, scopes[entity])

        try:
            self.store = ScopedStore()
            return self.build_gold(table)
        finally:
            self.store = original

    def build_gold(self, t):
        if t == "dim_client":
            return [
                {
                    k: r[k]
                    for k in [
                        "client_id",
                        "client_name",
                        "client_segment",
                        "city",
                        "province",
                        "country",
                        "is_active",
                    ]
                }
                for r in self.store.read("silver.clients")
            ]
        if t == "dim_carrier":
            return [
                {
                    k: r[k]
                    for k in [
                        "carrier_id",
                        "carrier_name",
                        "service_level",
                        "transport_type",
                        "is_active",
                    ]
                }
                for r in self.store.read("silver.carriers")
            ]
        if t == "dim_product":
            products = {}
            for r in sorted(
                self.store.read("silver.order_lines"),
                key=lambda r: (r["updated_at"], r["order_id"], r["line_number"]),
            ):
                products[r["product_code"]] = {
                    k: r[k]
                    for k in ["product_code", "product_description", "product_category"]
                }
            return list(products.values())
        if t == "dim_date":
            from datetime import timedelta

            first = datetime.fromisoformat(self.cfg.get("calendar_start", "2025-10-10"))
            last = datetime.fromisoformat(self.cfg.get("calendar_end", "2026-10-25"))
            if last < first:
                raise ValueError("Calendar end before start")
            out = []
            for day in range((last - first).days + 1):
                x = first + timedelta(days=day)
                out.append(
                    dict(
                        date_key=int(x.strftime("%Y%m%d")),
                        date=x.date().isoformat(),
                        year=x.year,
                        month=x.month,
                        day=x.day,
                        weekday=x.isoweekday(),
                    )
                )
            return out
        if t == "fact_order_line":
            return self.store.sql(
                """SELECT l.order_id,l.line_number,o.client_id,l.product_code,o.order_date,o.requested_delivery_date,o.order_status,o.currency,l.quantity,l.unit_price,l.discount_pct,line_amount(l.quantity,l.unit_price,l.discount_pct) AS line_amount,ROUND(l.quantity*l.unit_weight_kg,2) AS total_weight_kg FROM silver.order_lines l JOIN silver.orders o ON l.order_id=o.order_id"""
            )
        if t == "fact_shipment":
            return self.store.sql(
                """SELECT s.shipment_id,s.order_id,o.client_id,s.carrier_id,s.dispatch_at,s.planned_delivery_at,s.actual_delivery_at,s.shipment_status,s.origin_city,s.destination_city,s.distance_km,s.weight_kg,s.shipping_cost,CASE WHEN s.actual_delivery_at IS NULL THEN NULL WHEN s.actual_delivery_at>s.planned_delivery_at THEN 1 ELSE 0 END AS is_late FROM silver.shipments s JOIN silver.orders o ON s.order_id=o.order_id"""
            )
        if t == "fact_incident":
            return self.store.sql(
                """SELECT i.incident_id,i.shipment_id,s.carrier_id,o.client_id,i.incident_at,i.incident_type,i.severity,i.incident_status,i.resolved_at FROM silver.incidents i JOIN silver.shipments s ON s.shipment_id=i.shipment_id JOIN silver.orders o ON o.order_id=s.order_id"""
            )
        raise ValueError("Unknown Gold table")

    def run(self, path, layer="all", entity=None):
        if layer not in {"all", "bronze", "silver", "gold"}:
            raise ValueError("Unknown layer")
        if entity is not None and (
            layer == "all" or entity not in (GOLD_KEYS if layer == "gold" else ENTITIES)
        ):
            raise ValueError("Use a valid entity with one explicit layer")
        if layer in ["all", "bronze"]:
            for e in ([entity] if entity else ENTITIES):
                self.bronze(e, path)
        if layer in ["all", "silver"]:
            for e in ([entity] if entity else ENTITIES):
                self.silver(e, path)
        if layer in ["all", "gold"]:
            for t in ([entity] if entity else list(GOLD_KEYS)):
                self.gold(t, path)


GOLD_KEYS = {
    "dim_client": ["client_id"],
    "dim_carrier": ["carrier_id"],
    "dim_product": ["product_code"],
    "dim_date": ["date_key"],
    "fact_order_line": ["order_id", "line_number"],
    "fact_shipment": ["shipment_id"],
    "fact_incident": ["incident_id"],
}
