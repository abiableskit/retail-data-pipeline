"""Extract + load: move new landing files into the warehouse's raw layer.

I load first and transform later in dbt (ELT), so the raw data is always kept and I can re-run the cleaning.

- **Idempotent**: a manifest table records every file already loaded, so re-running never duplicates data.
- **Validated**: each record is checked against a schema. Bad records are not dropped silently;
  they go to `raw.quarantine` with the reason, so they can be inspected and replayed.
- **Atomic per file**: a file's rows, quarantine entries and manifest entry are committed together.
"""
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

# The shop's export uses three date styles, so I try each one in turn.
DATE_FORMATS = ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"]
# My schema: every field the warehouse needs, with its type. Anything that doesn't fit goes to quarantine.
REQUIRED = {
    "order_id": str,
    "order_ts": str,
    "customer_id": int,
    "product_sku": str,
    "quantity": int,
    "unit_price": (int, float),
    "discount_pct": int,
    "region": str,
    "channel": str,
    "status": str,
}

ORDER_COLUMNS = [
    "order_id", "order_ts", "customer_id", "product_sku", "quantity", "unit_price", "discount_pct",
    "region", "channel", "status", "_source_file", "_line_no", "_loaded_at",
]

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id VARCHAR, order_ts TIMESTAMP, customer_id INTEGER, product_sku VARCHAR,
    quantity INTEGER, unit_price DECIMAL(10,2), discount_pct INTEGER,
    region VARCHAR, channel VARCHAR, status VARCHAR,
    _source_file VARCHAR, _line_no INTEGER, _loaded_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw.quarantine (
    _source_file VARCHAR, _line_no INTEGER, raw_line VARCHAR, reason VARCHAR, _loaded_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw.load_manifest (
    file_name VARCHAR PRIMARY KEY, sha256 VARCHAR, rows_loaded INTEGER,
    rows_quarantined INTEGER, loaded_at TIMESTAMP
);
"""


class InvalidRecord(ValueError):
    pass


def parse_ts(value: str) -> datetime:
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise InvalidRecord(f"unrecognised timestamp '{value}'")


def validate(record: dict) -> tuple:
    """Return a typed row tuple, or raise InvalidRecord with a human-readable reason."""
    for key, typ in REQUIRED.items():
        if record.get(key) is None:
            raise InvalidRecord(f"missing {key}")
        # In Python True counts as a number, so I reject booleans separately.
        if not isinstance(record[key], typ) or isinstance(record[key], bool):
            raise InvalidRecord(f"{key} has wrong type")
    if record["quantity"] <= 0:
        raise InvalidRecord("quantity must be positive")
    if record["unit_price"] < 0:
        raise InvalidRecord("unit_price must not be negative")
    if not 0 <= record["discount_pct"] <= 100:
        raise InvalidRecord("discount_pct out of range")
    return (
        record["order_id"], parse_ts(record["order_ts"]), record["customer_id"],
        record["product_sku"], record["quantity"], record["unit_price"], record["discount_pct"],
        record["region"], record["channel"], record["status"],
    )


@dataclass
class IngestResult:
    files_loaded: int = 0
    files_skipped: int = 0
    rows_loaded: int = 0
    rows_quarantined: int = 0
    reasons: dict = field(default_factory=dict)


def ingest(landing: Path, warehouse: Path) -> IngestResult:
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    result = IngestResult()
    con = duckdb.connect(str(warehouse))
    try:
        con.execute(DDL)
        done = {r[0] for r in con.execute("SELECT file_name FROM raw.load_manifest").fetchall()}

        for path in sorted(landing.glob("*.jsonl")):
            # This is what makes re-runs safe (idempotent): a file already in the manifest is skipped.
            if path.name in done:
                result.files_skipped += 1
                continue
            content = path.read_bytes()
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            good, bad = [], []
            for line_no, line in enumerate(content.decode("utf-8", errors="replace").splitlines(), 1):
                if not line.strip():
                    continue
                try:
                    good.append((*validate(json.loads(line)), path.name, line_no, now))
                # One broken line goes to quarantine; the rest of the file still loads.
                except json.JSONDecodeError:
                    bad.append((path.name, line_no, line, "malformed json", now))
                except InvalidRecord as exc:
                    bad.append((path.name, line_no, line, str(exc), now))

            # One transaction per file: orders, quarantine entries and the manifest line are saved together or not at all.
            con.begin()
            try:
                if good:  # bulk insert through a DataFrame: far faster than row-by-row inserts
                    good_df = pd.DataFrame(good, columns=ORDER_COLUMNS)  # noqa: F841 (read by DuckDB)
                    con.execute("INSERT INTO raw.orders SELECT * FROM good_df")
                if bad:
                    # Placeholders (?) instead of pasting values into SQL, so odd text in a bad record can't break the query.
                    con.executemany("INSERT INTO raw.quarantine VALUES (?,?,?,?,?)", bad)
                con.execute(
                    "INSERT INTO raw.load_manifest VALUES (?,?,?,?,?)",
                    [path.name, hashlib.sha256(content).hexdigest(), len(good), len(bad), now],
                )
                con.commit()
            except Exception:
                con.rollback()
                raise

            result.files_loaded += 1
            result.rows_loaded += len(good)
            result.rows_quarantined += len(bad)
            for *_, reason, _ in bad:
                result.reasons[reason] = result.reasons.get(reason, 0) + 1
    finally:
        con.close()
    return result
