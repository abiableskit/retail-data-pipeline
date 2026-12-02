"""Paths used by every pipeline stage. Override with environment variables."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("PIPELINE_DATA_DIR", ROOT / "data"))
LANDING_DIR = DATA_DIR / "landing"          # raw files arrive here from the source system
WAREHOUSE_PATH = Path(os.getenv("WAREHOUSE_PATH", DATA_DIR / "warehouse.duckdb"))
DBT_DIR = ROOT / "transform"
