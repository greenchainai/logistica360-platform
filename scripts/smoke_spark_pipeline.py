"""Local Spark/Delta fixture through all layers; no Fabric credentials required.

Install requirements-spark-local.txt and Java. Delta jars resolve through Maven
unless LOGISTICA_DELTA_JARS supplies explicit local paths. Small-fixture Spark
metadata parallelism is a test setting, not a Fabric production recommendation.
"""


def synthetic_fixture(project):
    import csv
    from logistica360 import ENTITIES

    raw = {}
    for entity in ENTITIES:
        with (project / f"data/raw/initial/{entity}.csv").open(
            newline="", encoding="utf-8"
        ) as handle:
            raw[entity] = list(csv.DictReader(handle))
    ship = next(
        s
        for s in raw["shipments"]
        if s["shipment_id"] == raw["incidents"][0]["shipment_id"]
    )
    ids = {raw["orders"][0]["order_id"], ship["order_id"]}
    orders = [o for o in raw["orders"] if o["order_id"] in ids]
    ships = [s for s in raw["shipments"] if s["order_id"] in ids]
    select = {
        "orders": orders,
        "clients": [
            x
            for x in raw["clients"]
            if x["client_id"] in {o["client_id"] for o in orders}
        ],
        "carriers": [
            x
            for x in raw["carriers"]
            if x["carrier_id"] in {s["carrier_id"] for s in ships}
        ],
        "order_lines": [x for x in raw["order_lines"] if x["order_id"] in ids],
        "shipments": ships,
        "incidents": [
            x
            for x in raw["incidents"]
            if x["shipment_id"] in {s["shipment_id"] for s in ships}
        ],
    }
    return select


def main():
    from pathlib import Path
    import csv, json, hashlib, sys, tempfile, time, os, argparse
    from pyspark.sql import SparkSession

    project = Path(__file__).resolve().parents[1]
    r = project
    sys.path.insert(0, str(project / "lib"))
    sys.path.insert(0, str(project))
    from logistica360 import ENTITIES, EXPECTED, Engine, GOLD_KEYS

    parser = argparse.ArgumentParser()
    parser.add_argument("--multiformat", action="store_true")
    args = parser.parse_args()
    if args.multiformat:
        from multiformat_engine import multiformat_engine
        from scripts.generate_multiformat_data import generate_publication

        factory = multiformat_engine
    else:
        factory = Engine
    select = synthetic_fixture(project)
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        folder = root / "input"
        folder.mkdir()
        files = []
        for entity in ENTITIES:
            path = folder / (entity + ".csv")
            with path.open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=EXPECTED[entity])
                w.writeheader()
                w.writerows(select[entity])
            files.append(
                {
                    "file": path.name,
                    "rows": len(select[entity]),
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }
            )
        (folder / "manifest.json").write_text(
            json.dumps(
                {
                    "mode": "initial_snapshot",
                    "timezone": "Europe/Madrid",
                    "export_completed_at": "2026-10-10T00:00:00",
                    "files": files,
                }
            )
        )
        if args.multiformat:
            generate_publication(folder, page_size=1)
        jars = os.environ.get("LOGISTICA_DELTA_JARS")
        builder = (
            SparkSession.builder.master("local[2]")
            .appName("native-smoke")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.sql.warehouse.dir", str(root / "warehouse"))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        if jars:
            builder = builder.config("spark.jars", jars)
        else:
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        cfg = json.loads((project / "config/config.local.example.json").read_text())
        cfg.update(
            local_source_root=str(root),
            landing_root=str(root / "landing"),
            single_writer_ack=True,
            max_driver_rows=1,
        )
        try:
            e = factory(cfg, spark)
            started = time.perf_counter()
            for entity in ENTITIES:
                e.bronze(entity, "input")
                print("BRONZE", entity, flush=True)
            for entity in ENTITIES:
                e.silver(entity, "input")
                print("SILVER", entity, flush=True)
            for table in GOLD_KEYS:
                e.gold(table, "input")
                print("GOLD", table, flush=True)
            counts = {entity: e.store.count("silver." + entity) for entity in ENTITIES}
            assert all(counts[e] == len(select[e]) for e in ENTITIES)
            # A second publication modifies a parent; dependent facts must be refreshed.
            changed_order = dict(select["orders"][0])
            changed_order["client_id"] = next(
                c["client_id"]
                for c in select["clients"]
                if c["client_id"] != changed_order["client_id"]
            )
            changed_order["updated_at"] = "2026-10-10T12:00:00"
            delta_folder = root / "delta_input"
            delta_folder.mkdir()
            files = []
            for entity in ENTITIES:
                rows = [changed_order] if entity == "orders" else []
                target = delta_folder / (entity + ".csv")
                with target.open("w", newline="") as handle:
                    writer = csv.DictWriter(handle, fieldnames=EXPECTED[entity])
                    writer.writeheader()
                    writer.writerows(rows)
                files.append(
                    {
                        "file": target.name,
                        "rows": len(rows),
                        "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
                    }
                )
            (delta_folder / "manifest.json").write_text(
                json.dumps(
                    {
                        "mode": "delta_upsert",
                        "timezone": "Europe/Madrid",
                        "export_completed_at": "2026-10-11T00:00:00",
                        "files": files,
                    }
                )
            )
            if args.multiformat:
                generate_publication(delta_folder, page_size=1)
            for entity in ENTITIES:
                e.bronze(entity, "delta_input")
            for entity in ENTITIES:
                e.silver(entity, "delta_input")
            from incremental import distributed_plan

            _, delta_batch = e.manifest("delta_input")
            persisted = distributed_plan(
                e,
                "orders",
                delta_batch,
                spark.table("silver.orders").where(
                    "order_id = '" + changed_order["order_id"] + "'"
                ),
            )
            assert persisted.where("_plan_action = 'UPDATE'").count() == 1
            for table in GOLD_KEYS:
                e.gold(table, "delta_input")
                expected = e.build_gold(table)
                actual = spark.table("gold." + table).select(*expected.columns)
                assert expected.exceptAll(actual).limit(1).count() == 0, table
                assert actual.exceptAll(expected).limit(1).count() == 0, table
                print("INCREMENTAL_EQUALS_FULL", table, flush=True)
            report = {
                "backend": "Local Spark 4.0.1 + Delta 4.0.0; NOT Microsoft Fabric",
                "source_formats": (
                    ["CSV", "JSON", "JSONL"] if args.multiformat else ["CSV"]
                ),
                "fixture_rows": {k: len(v) for k, v in select.items()},
                "silver_counts": counts,
                "incremental_parent_change_equals_full": True,
                "pre_silver_plan_reused_after_commit": True,
                "gold_tables": list(GOLD_KEYS),
                "max_driver_rows_control_limit": 1,
                "seconds": time.perf_counter() - started,
                "status": "PASS",
            }
            (project / "build").mkdir(exist_ok=True)
            (
                project
                / "build"
                / (
                    "spark_smoke_multiformat_report.json"
                    if args.multiformat
                    else "spark_smoke_report.json"
                )
            ).write_text(json.dumps(report, indent=2))
            print(json.dumps(report), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
