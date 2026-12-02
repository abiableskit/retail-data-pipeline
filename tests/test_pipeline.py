import json
from datetime import date

import duckdb
import pytest

from pipeline import config
from pipeline.ingest import InvalidRecord, ingest, parse_ts, validate
from pipeline.source import generate

GOOD = {
    "order_id": "ORD-1", "order_ts": "2025-01-02T10:00:00Z", "customer_id": 5,
    "product_sku": "SKU-001", "quantity": 2, "unit_price": 79.0, "discount_pct": 10,
    "region": " North ", "channel": "web", "status": "completed",
}


# ---------- validation ----------
@pytest.mark.parametrize("value", ["2025-01-02T10:00:00Z", "2025-01-02 10:00:00", "02/01/2025 10:00"])
def test_parse_ts_accepts_all_source_formats(value):
    ts = parse_ts(value)
    assert (ts.year, ts.month, ts.day, ts.hour) == (2025, 1, 2, 10)


@pytest.mark.parametrize("change,reason", [
    ({"customer_id": None}, "missing customer_id"),
    ({"quantity": -1}, "quantity must be positive"),
    ({"quantity": "2"}, "quantity has wrong type"),
    ({"quantity": True}, "quantity has wrong type"),
    ({"discount_pct": 150}, "discount_pct out of range"),
    ({"order_ts": "yesterday"}, "unrecognised timestamp"),
])
def test_validate_rejects_bad_records(change, reason):
    with pytest.raises(InvalidRecord, match=reason):
        validate({**GOOD, **change})


def test_validate_accepts_good_record():
    row = validate(GOOD)
    assert row[0] == "ORD-1" and row[4] == 2


# ---------- source ----------
def test_source_is_deterministic_and_messy(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate(date(2025, 1, 1), date(2025, 1, 31), a)
    generate(date(2025, 1, 1), date(2025, 1, 31), b)
    files = sorted(p.name for p in a.iterdir())
    assert len(files) == 31
    assert all((a / f).read_text() == (b / f).read_text() for f in files)

    lines = "".join((a / f).read_text() for f in files).splitlines()
    parsed = [json.loads(line) for line in lines if not line.startswith('{"order_id": "ORD-BROKEN"')]
    ids = [r["order_id"] for r in parsed]
    assert len(ids) > len(set(ids)), "expected some re-sent duplicate orders"
    assert len({r["region"] for r in parsed}) > 4, "expected inconsistent region spellings"


# ---------- ingestion ----------
def write(landing, name, records):
    landing.mkdir(parents=True, exist_ok=True)
    (landing / name).write_text("\n".join(r if isinstance(r, str) else json.dumps(r) for r in records))


def test_ingest_loads_quarantines_and_is_idempotent(tmp_path):
    landing, wh = tmp_path / "landing", tmp_path / "wh.duckdb"
    write(landing, "orders_1.jsonl", [GOOD, {**GOOD, "order_id": "ORD-2", "quantity": 0}, "{broken"])

    r1 = ingest(landing, wh)
    assert (r1.files_loaded, r1.rows_loaded, r1.rows_quarantined) == (1, 1, 2)
    assert r1.reasons == {"quantity must be positive": 1, "malformed json": 1}

    r2 = ingest(landing, wh)  # same files again
    assert (r2.files_loaded, r2.files_skipped, r2.rows_loaded) == (0, 1, 0)

    write(landing, "orders_2.jsonl", [{**GOOD, "order_id": "ORD-3"}])
    r3 = ingest(landing, wh)
    assert (r3.files_loaded, r3.rows_loaded) == (1, 1)

    con = duckdb.connect(str(wh), read_only=True)
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] == 2
    assert con.execute("SELECT count(*) FROM raw.load_manifest").fetchone()[0] == 2
    con.close()


# ---------- end to end (runs dbt) ----------
@pytest.fixture
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "LANDING_DIR", tmp_path / "landing")
    monkeypatch.setattr(config, "WAREHOUSE_PATH", tmp_path / "warehouse.duckdb")
    return tmp_path


def test_end_to_end_incremental(isolated):
    from pipeline.run import main

    main(["all", "--start", "2025-01-01", "--end", "2025-01-20"])
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    first = con.execute("SELECT count(*) FROM marts.fct_orders").fetchone()[0]
    assert first > 0
    # duplicates were resolved and messy values standardised
    assert con.execute("SELECT count(*) - count(DISTINCT order_id) FROM marts.fct_orders").fetchone()[0] == 0
    assert {r[0] for r in con.execute("SELECT DISTINCT region FROM marts.fct_orders").fetchall()} \
        == {"North", "South", "East", "West"}
    con.close()

    # a second batch of days is processed incrementally on top of the first
    main(["all", "--start", "2025-01-01", "--end", "2025-01-31"])
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    second = con.execute("SELECT count(*) FROM marts.fct_orders").fetchone()[0]
    assert second > first
    assert con.execute("SELECT max(date) FROM marts.sales_orders").fetchone()[0] == date(2025, 1, 31)
    con.close()
