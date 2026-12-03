"""Simulated source system: an online shop that exports one JSON-lines file of orders per day.

Like real exports, the files are messy. They contain:
- duplicate orders that are re-sent later with an updated status
- several date formats
- region names in inconsistent case, with stray whitespace
- missing customer IDs, negative quantities and unknown product SKUs
- the occasional corrupted line
I added these problems on purpose: the rest of the pipeline has to cope with all of it, as it would with a real export.
"""
import csv
import json
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np

from .config import DBT_DIR

REGIONS = ["north", "south", "east", "west"]
REGION_P = [0.30, 0.20, 0.28, 0.22]
CHANNELS = ["web", "app", "marketplace"]
CHANNEL_P = [0.55, 0.30, 0.15]
DATE_FORMATS = ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"]


def load_catalog() -> list[dict]:
    with open(DBT_DIR / "seeds" / "products.csv", newline="") as f:
        return list(csv.DictReader(f))


def _messy_region(rng, region: str) -> str:
    style = rng.integers(0, 4)
    return [region, region.upper(), region.title(), f" {region.title()} "][style]


def generate_day(day: date, rng: np.random.Generator, catalog: list[dict], order_seq: list[int]) -> list[str]:
    """Return the raw lines of one day's export file."""
    t = (day - date(2024, 1, 1)).days
    seasonal = 1 + 0.35 * np.exp(-((day.timetuple().tm_yday - 335) ** 2) / (2 * 25**2))
    weekend = 1.2 if day.weekday() >= 5 else 1.0
    n = rng.poisson(40 * (1.25 ** (t / 365)) * seasonal * weekend)

    skus = [p["product_sku"] for p in catalog]
    weights = np.array([float(p["popularity"]) for p in catalog])
    prices = {p["product_sku"]: float(p["unit_price"]) for p in catalog}

    lines = []
    for _ in range(n):
        order_seq[0] += 1
        ts = datetime.combine(day, datetime.min.time()) + timedelta(seconds=int(rng.integers(0, 86400)))
        sku = str(rng.choice(skus, p=weights / weights.sum()))
        record = {
            "order_id": f"ORD-{order_seq[0]:07d}",
            "order_ts": ts.strftime(DATE_FORMATS[rng.choice(3, p=[0.8, 0.15, 0.05])]),
            "customer_id": int(rng.integers(1, 15000)),
            "product_sku": sku,
            "quantity": int(rng.choice([1, 2, 3, 4], p=[0.68, 0.2, 0.08, 0.04])),
            "unit_price": prices[sku],
            "discount_pct": int(rng.choice([0, 10, 20], p=[0.75, 0.18, 0.07])),
            "region": _messy_region(rng, str(rng.choice(REGIONS, p=REGION_P))),
            "channel": str(rng.choice(CHANNELS, p=CHANNEL_P)),
            "status": str(rng.choice(["completed", "cancelled", "returned"], p=[0.93, 0.04, 0.03])),
        }
        # --- data quality problems ---
        roll = rng.random()
        if roll < 0.005:
            record["customer_id"] = None
        elif roll < 0.008:
            record["quantity"] = -record["quantity"]
        elif roll < 0.010:
            # A product that isn't in the catalogue, to test the relationships check.
            record["product_sku"] = "SKU-999"  # not in the catalog
        lines.append(json.dumps(record))
        if rng.random() < 0.01:  # re-sent later with a new status
            lines.append(json.dumps({**record, "status": "returned"}))
    if n and rng.random() < 0.1:
        lines.insert(int(rng.integers(0, len(lines))), '{"order_id": "ORD-BROKEN", "quantity": ')
    return lines


def generate(start: date, end: date, landing: Path, seed: int = 7) -> list[Path]:
    """Write one file per day into the landing folder. Existing files are left alone."""
    landing.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    catalog = load_catalog()
    order_seq = [0]
    written = []
    day = start
    while day <= end:
        lines = generate_day(day, rng, catalog, order_seq)
        path = landing / f"orders_{day:%Y-%m-%d}.jsonl"
        if not path.exists():
            path.write_text("\n".join(lines) + "\n")
            written.append(path)
        day += timedelta(days=1)
    return written
