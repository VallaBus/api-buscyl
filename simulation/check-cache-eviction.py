"""Compare eight rolling 31-day windows with a cold, exact reference."""

from collections import Counter
from datetime import date, timedelta
from pathlib import Path
import csv
import hashlib
import io
import json
import sys
import zipfile


KEYS = {
    "agency.txt": ("agency_id",),
    "routes.txt": ("route_id",),
    "stops.txt": ("stop_id",),
    "trips.txt": ("trip_id",),
    "stop_times.txt": ("trip_id", "stop_sequence"),
    "shapes.txt": ("shape_id", "shape_pt_sequence"),
    "calendar_dates.txt": ("service_id", "date"),
}


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def collect(path):
    manifest = read(path / "manifest.json")
    archive = (path / "gtfs-static.zip").read_bytes()
    assert hashlib.sha256(archive).hexdigest() == manifest.pop("zipSha256")
    manifest.pop("generationId")
    first = date.fromisoformat(path.name)
    dates = [day["date"] for day in manifest["counts"]]
    assert dates == [str(first + timedelta(days=i)) for i in range(31)]
    snapshots = {d: read(path / (d + ".json")) for d in dates}
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        assert len(set(z.namelist())) == len(z.namelist())
        tables = {name: z.read(name) for name in z.namelist()}
    return manifest, snapshots, tables


def traffic(path):
    result = read(path / "traffic.json")
    return result["stats"]["local"], Counter(map(tuple, result["requests"]))


def check(root):
    days = sorted(d.name for d in (root / "reference").glob("????-??-??"))
    assert len(days) == 8
    rows = saved = 0
    print("date local before after static_before static_after oldest_hours")
    for day in days:
        exact, base, installed = [
            root / variant / day for variant in ("reference", "base", "installed")
        ]
        rm, rs, rt = collect(exact)
        bm, bs, bt = collect(base)
        am, current, at = collect(installed)
        # Compare the entire table contents, including headers, order and repeated rows.
        assert rt == bt == at and rs == bs == current, day
        assert bm == am, day  # Includes original list and arrival receipt times.
        for key in (
            "lineId",
            "routeIds",
            "operatorId",
            "counts",
            "dateFrom",
            "dateTo",
            "sourceFingerprint",
        ):
            assert rm[key] == am[key], (day, key)
        assert set(rt) == set(KEYS) and not am["listRefreshPending"], day
        for name, content in rt.items():
            table = csv.DictReader(io.StringIO(content.decode("utf-8")))
            ids = [tuple(row[k] for k in KEYS[name]) for row in table]
            assert len(set(ids)) == len(ids), (day, name)
            rows += len(ids)
        receipts = [
            timestamp
            for field in ("listFetchedAt", "arrivalFetchedAt")
            for values in am[field].values()
            for timestamp in values.values()
        ]
        now = max(rm["fetchedAt"].values())
        assert max(receipts) <= now, day

        local, before = traffic(base)
        same, after = traffic(installed)
        assert local == same and not after - before, day
        removed = before - after
        assert all(
            phase == "collect" and name.startswith(("topology/", "cartography/"))
            for phase, name, _, _ in removed
        ), day
        assert removed.total() == 6, day
        saved += removed.total()
        warm = local["warm"]
        assert warm == sum(n for row, n in before.items() if row[0] == "warm")
        print(
            day,
            sum(local.values()),
            before.total(),
            after.total(),
            before.total() - warm,
            after.total() - warm,
            (now - min(receipts)) / 3600,
        )
    print(f"{rows} identical rows, {saved} fewer simulated origin requests")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
