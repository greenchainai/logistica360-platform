"""Deterministic raw_v2 reproduction. Importing does not generate files.

The order-to-shipments index avoids scanning every shipment for every order.
Only the existing generator's synthetic corrections are applied; no real data.
"""

import argparse, csv, json, random, hashlib, copy
from pathlib import Path
from datetime import datetime, timedelta


def generate(output):
    R = random.Random(3602026)
    root = output
    root.mkdir(parents=True, exist_ok=True)
    D = {
        k: []
        for k in [
            "clients",
            "orders",
            "order_lines",
            "carriers",
            "shipments",
            "incidents",
        ]
    }
    cities = [
        ("Madrid", "Madrid", "28001"),
        ("Barcelona", "Barcelona", "08001"),
        ("Valencia", "Valencia", "46001"),
        ("Sevilla", "Sevilla", "41001"),
        ("Bilbao", "Bizkaia", "48001"),
        ("Zaragoza", "Zaragoza", "50001"),
    ]

    def ts(d):
        return d.strftime("%Y-%m-%dT%H:%M:%S")

    def add(k, **x):
        D[k].append(x)
        return x

    def client(i, d):
        c, p, z = R.choice(cities)
        return add(
            "clients",
            client_id=f"CLI-{i:05}",
            client_name=f"Cliente Sintético {i:05} SL",
            tax_id=f"SYN-{i:08}",
            client_segment=R.choice(["PYME", "GRAN_EMPRESA", "MINORISTA"]),
            city=c,
            province=p,
            postal_code=z,
            country="ES",
            registration_date=d.date().isoformat(),
            is_active=True,
            created_at=ts(d),
            updated_at=ts(d),
        )

    for i in range(1, 1001):
        client(i, datetime(2025, 1, 1))
    for i in range(1, 31):
        add(
            "carriers",
            carrier_id=f"CAR-{i:03}",
            carrier_name=f"Transportista Sintético {i:03}",
            transport_type="ROAD",
            service_level="EXPRESS" if i % 3 == 0 else "STANDARD",
            country="ES",
            is_active=True,
            created_at="2025-01-01T00:00:00",
            updated_at="2025-01-01T00:00:00",
        )
    norder = nship = nincident = 0
    order_shipments = {}
    cut = datetime(2026, 10, 10)

    def order(d, asof):
        nonlocal norder, nship, nincident
        norder += 1
        oid = f"ORD-{norder:07}"
        dest = R.choice(cities)
        due = d + timedelta(days=5)
        o = add(
            "orders",
            order_id=oid,
            client_id=R.choice(D["clients"])["client_id"],
            order_date=d.date().isoformat(),
            requested_delivery_date=due.date().isoformat(),
            order_status="CONFIRMED",
            sales_channel=R.choice(["WEB", "EDI", "SALES"]),
            destination_city=dest[0],
            destination_province=dest[1],
            destination_postal_code=dest[2],
            destination_country="ES",
            currency="EUR",
            created_at=ts(d),
            updated_at=ts(d),
        )
        weight = 0
        for line in range(1, R.randint(1, 4) + 1):
            p = R.randint(1, 300)
            q = R.randint(1, 20)
            w = round(R.uniform(0.2, 15), 2)
            weight += q * w
            add(
                "order_lines",
                order_id=oid,
                line_number=line,
                product_code=f"PRD-{p:04}",
                product_description=f"Producto sintético {p:04}",
                product_category=["HOGAR", "INDUSTRIA", "ALIMENTACION"][p % 3],
                quantity=q,
                unit_price=round(5 + (p * 7) % 190, 2),
                discount_pct=R.choice([0, 0, 5, 10]),
                unit_weight_kg=w,
                created_at=ts(d),
                updated_at=ts(d),
            )
        count = 2 if R.random() < 0.2 else 1
        all_delivered = True
        for j in range(count):
            nship += 1
            carrier = R.choice(D["carriers"])
            distance = R.randint(30, 1100)
            dispatch = d + timedelta(days=1)
            plan = dispatch + timedelta(
                days=2 if carrier["service_level"] == "EXPRESS" else 4
            )
            risk = (
                0.09
                + 0.23 * (distance > 650)
                + 0.13 * (d.weekday() >= 4)
                + 0.08 * (carrier["service_level"] == "STANDARD")
            )
            late = R.random() < risk
            actual = plan + timedelta(
                hours=R.randint(8, 72) if late else -R.randint(0, 18)
            )
            delivered = actual < asof
            sent = dispatch < asof
            all_delivered &= delivered
            s = add(
                "shipments",
                shipment_id=f"SHP-{nship:07}",
                order_id=oid,
                carrier_id=carrier["carrier_id"],
                origin_city="Madrid",
                origin_province="Madrid",
                destination_city=dest[0],
                destination_province=dest[1],
                dispatch_at=ts(dispatch) if sent else "",
                planned_delivery_at=ts(plan),
                actual_delivery_at=ts(actual) if delivered else "",
                shipment_status=(
                    "DELIVERED" if delivered else ("IN_TRANSIT" if sent else "PLANNED")
                ),
                distance_km=distance,
                weight_kg=round(weight / count, 2),
                shipping_cost=round(12 + distance * 0.07 + weight / count * 0.08, 2),
                created_at=ts(d),
                updated_at=ts(actual) if delivered else ts(dispatch if sent else d),
            )
            order_shipments.setdefault(oid, []).append(s)
            if late and sent and R.random() < 0.55:
                nincident += 1
                when = dispatch + timedelta(hours=6)
                if when < asof:
                    add(
                        "incidents",
                        incident_id=f"INC-{nincident:07}",
                        shipment_id=s["shipment_id"],
                        incident_at=ts(when),
                        incident_type=R.choice(
                            ["TRAFFIC", "BREAKDOWN", "WEATHER", "ADDRESS_ISSUE"]
                        ),
                        severity=R.choice(["LOW", "MEDIUM", "HIGH"]),
                        incident_status="RESOLVED" if delivered else "OPEN",
                        description="Incidencia simulada de transporte",
                        resolved_at=ts(actual) if delivered else "",
                        created_at=ts(when),
                        updated_at=ts(actual) if delivered else ts(when),
                    )
        o["order_status"] = "DELIVERED" if all_delivered else "CONFIRMED"
        if all_delivered:
            o["updated_at"] = max(s["updated_at"] for s in D["shipments"][-count:])

    for i in range(10000):
        order(datetime(2025, 10, 10) + timedelta(seconds=R.randrange(365 * 86400)), cut)
    counts = {}

    def write(folder, rows, stamp, kind):
        folder.mkdir(parents=True, exist_ok=True)
        files = []
        for k, rs in rows.items():
            path = folder / (k + ".csv")
            with path.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(D[k][0]))
                w.writeheader()
                w.writerows(rs)
            files.append(
                dict(
                    file=path.name,
                    rows=len(rs),
                    sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                )
            )
        (folder / "manifest.json").write_text(
            json.dumps(
                dict(
                    export_completed_at=ts(stamp),
                    timezone="Europe/Madrid",
                    mode=kind,
                    files=files,
                ),
                indent=2,
            ),
            encoding="utf-8",
        )
        counts[str(folder.relative_to(root))] = {k: len(v) for k, v in rows.items()}

    write(root / "data/raw/initial", D, cut, "initial_snapshot")
    anomalies = []
    for day in range(10):
        now = cut + timedelta(days=day + 1)
        before = {k: len(v) for k, v in D.items()}
        changes = {k: [] for k in D}
        for i in range(5):
            client(len(D["clients"]) + 1, now - timedelta(hours=8))
        for i in range(100):
            order(now - timedelta(hours=12), now)
        for s in D["shipments"][: before["shipments"]]:
            if s["shipment_status"] != "DELIVERED" and datetime.fromisoformat(
                s["planned_delivery_at"]
            ) < now - timedelta(days=2):
                s.update(
                    dispatch_at=s["dispatch_at"]
                    or ts(datetime.fromisoformat(s["created_at"]) + timedelta(days=1)),
                    actual_delivery_at=ts(now - timedelta(hours=3)),
                    shipment_status="DELIVERED",
                    updated_at=ts(now - timedelta(hours=3)),
                )
                changes["shipments"].append(copy.deepcopy(s))
                for inc in D["incidents"]:
                    if (
                        inc["shipment_id"] == s["shipment_id"]
                        and inc["incident_status"] == "OPEN"
                    ):
                        inc.update(
                            incident_status="RESOLVED",
                            resolved_at=s["actual_delivery_at"],
                            updated_at=s["updated_at"],
                        )
                        changes["incidents"].append(copy.deepcopy(inc))
        for o in D["orders"][: before["orders"]]:
            if o["order_status"] != "DELIVERED" and all(
                s["shipment_status"] == "DELIVERED"
                for s in order_shipments[o["order_id"]]
            ):
                o.update(
                    order_status="DELIVERED", updated_at=ts(now - timedelta(hours=2))
                )
                changes["orders"].append(copy.deepcopy(o))
        c = R.choice(D["clients"][:1000])
        c.update(
            city=" " + c["city"].upper() + " ", updated_at=ts(now - timedelta(hours=1))
        )
        changes["clients"].append(copy.deepcopy(c))
        for k in D:
            changes[k] += copy.deepcopy(D[k][before[k] :])
        if day == 2:
            changes["shipments"].append(copy.deepcopy(changes["shipments"][0]))
            anomalies.append(
                dict(
                    day=now.date().isoformat(),
                    table="shipments",
                    key=changes["shipments"][0]["shipment_id"],
                    issue="duplicate_exact",
                )
            )
        if day == 4:
            line = changes["order_lines"][0]
            line["quantity"] = -3
            anomalies.append(
                dict(
                    day=now.date().isoformat(),
                    table="order_lines",
                    key=[line["order_id"], line["line_number"]],
                    issue="negative_quantity",
                )
            )
        write(
            root / f"data/raw/daily/{now.date()}/export_001",
            changes,
            now,
            "delta_upsert",
        )
    # Validate source keys and relationships (before intentional exported anomalies).
    keys = {
        "clients": ["client_id"],
        "orders": ["order_id"],
        "order_lines": ["order_id", "line_number"],
        "carriers": ["carrier_id"],
        "shipments": ["shipment_id"],
        "incidents": ["incident_id"],
    }
    for k, cols in keys.items():
        assert len({tuple(r[c] for c in cols) for r in D[k]}) == len(D[k])
    for child, fk, parent, pk in [
        ("orders", "client_id", "clients", "client_id"),
        ("order_lines", "order_id", "orders", "order_id"),
        ("shipments", "order_id", "orders", "order_id"),
        ("shipments", "carrier_id", "carriers", "carrier_id"),
        ("incidents", "shipment_id", "shipments", "shipment_id"),
    ]:
        valid = {r[pk] for r in D[parent]}
        assert all(r[fk] in valid for r in D[child])
    (root / "validation_summary.json").write_text(
        json.dumps(
            dict(
                seed=3602026,
                counts=counts,
                checks={"unique_business_keys": "PASS", "foreign_keys": "PASS"},
                intentional_export_anomalies=anomalies,
            ),
            indent=2,
        )
    )
    (root / "data_dictionary.json").write_text(
        json.dumps(
            {
                k: dict(
                    primary_key=keys[k],
                    columns=list(v[0]),
                    nullable=[
                        c
                        for c in v[0]
                        if c in ["actual_delivery_at", "dispatch_at", "resolved_at"]
                    ],
                )
                for k, v in D.items()
            },
            indent=2,
        )
    )
    return counts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("build/generated_raw_v2"))
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    if args.output.exists() and any(args.output.iterdir()) and not args.overwrite:
        parser.error(
            "Output must be empty; choose another folder or use --overwrite deliberately"
        )
    print(json.dumps(generate(args.output), indent=2))


if __name__ == "__main__":
    main()
