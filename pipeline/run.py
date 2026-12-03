"""Pipeline orchestrator.

    python -m pipeline.run all                        # generate → ingest → transform (dbt build)
    python -m pipeline.run generate --start 2024-01-01 --end 2025-12-31
    python -m pipeline.run ingest
    python -m pipeline.run transform [--full-refresh]
    python -m pipeline.run report
"""
import argparse
import logging
import os
import sys
import time
from contextlib import contextmanager
from datetime import date

import duckdb

from . import config
from .ingest import ingest
from .source import generate

log = logging.getLogger("pipeline")


@contextmanager
# I time and log every step, so when a run is slow or fails I can see exactly where.
def step(name: str):
    log.info("START %s", name)
    t0 = time.perf_counter()
    yield
    log.info("DONE  %s in %.1fs", name, time.perf_counter() - t0)


def do_generate(start: date, end: date) -> None:
    with step("generate source files"):
        written = generate(start, end, config.LANDING_DIR)
        log.info("  %d new files in %s", len(written), config.LANDING_DIR)


def do_ingest() -> None:
    with step("ingest landing → raw"):
        r = ingest(config.LANDING_DIR, config.WAREHOUSE_PATH)
        log.info("  files loaded %d, skipped (already loaded) %d", r.files_loaded, r.files_skipped)
        log.info("  rows loaded %d, quarantined %d %s", r.rows_loaded, r.rows_quarantined, r.reasons or "")


def do_transform(full_refresh: bool = False) -> None:
    from dbt.cli.main import dbtRunner

    with step("transform raw → staging → marts (dbt build)"):
        os.environ["WAREHOUSE_PATH"] = str(config.WAREHOUSE_PATH)
        args = ["build", "--project-dir", str(config.DBT_DIR), "--profiles-dir", str(config.DBT_DIR)]
        if full_refresh:
            args.append("--full-refresh")
        res = dbtRunner().invoke(args)
        # If any model or data test fails, I stop the run so nobody gets numbers from a broken build.
        if not res.success:
            raise SystemExit("dbt build failed (a model errored or a data test failed)")


def do_report() -> None:
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    queries = {
        "Raw rows": "SELECT count(*) FROM raw.orders",
        "Quarantined rows": "SELECT count(*) FROM raw.quarantine",
        "Orders in fct_orders": "SELECT count(*) FROM marts.fct_orders",
        "Customers": "SELECT count(*) FROM marts.dim_customers",
        "Net revenue": "SELECT round(sum(net_revenue), 2) FROM marts.fct_orders",
        "Date range": "SELECT min(order_date) || ' → ' || max(order_date) FROM marts.fct_orders",
    }
    print("\nWarehouse summary")
    for label, q in queries.items():
        print(f"  {label:<22} {con.execute(q).fetchone()[0]:,}" if label != "Date range"
              else f"  {label:<22} {con.execute(q).fetchone()[0]}")
    print("\nTop quarantine reasons")
    for reason, n in con.execute(
        "SELECT reason, count(*) n FROM raw.quarantine GROUP BY 1 ORDER BY n DESC"
    ).fetchall():
        print(f"  {reason:<30} {n:,}")
    con.close()


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    p = argparse.ArgumentParser(prog="pipeline", description="Retail orders ELT pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("all", "generate"):
        s = sub.add_parser(name)
        s.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
        s.add_argument("--end", type=date.fromisoformat, default=date(2025, 12, 31))
    sub.add_parser("ingest")
    t = sub.add_parser("transform")
    t.add_argument("--full-refresh", action="store_true")
    sub.add_parser("report")
    a = p.parse_args(argv)

    if a.cmd in ("all", "generate"):
        do_generate(a.start, a.end)
    if a.cmd in ("all", "ingest"):
        do_ingest()
    if a.cmd in ("all", "transform"):
        do_transform(getattr(a, "full_refresh", False))
    if a.cmd in ("all", "report"):
        do_report()
    return 0


if __name__ == "__main__":
    sys.exit(main())
