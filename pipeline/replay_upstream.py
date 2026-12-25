"""
Stands in for the upstream systems: releases WMS and supplier portal files up to a day, and replays the
ERP tables in the `erp` database as they stood at the end of that day.
"""

import csv
import os
import re
import shutil
from datetime import date, datetime, time, timedelta
from pathlib import Path

import psycopg2

FILE_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})\.\w+$")
FOLDERS = ["wms", "portal"]

DDL = """
create table if not exists suppliers (
    supplier_id text primary key, supplier_name text, promised_lead_days int, updated_at timestamp not null);
create table if not exists items (
    sku text primary key, item_name text, category text, supplier_id text, unit_cost numeric(12, 2),
    unit_price numeric(12, 2), case_pack int, updated_at timestamp not null);
create table if not exists purchase_orders (
    po_id text primary key, supplier_id text, warehouse_id text, order_date date, status text,
    created_at timestamp, updated_at timestamp not null);
create table if not exists po_lines (
    po_line_id text primary key, po_id text, line_number int, sku text, warehouse_id text, qty_ordered int,
    unit_cost numeric(12, 2), promised_date date, status text, created_at timestamp, updated_at timestamp not null);
create index if not exists ix_purchase_orders_updated_at on purchase_orders (updated_at);
create index if not exists ix_po_lines_updated_at on po_lines (updated_at);
"""


def erp_connection():
    return psycopg2.connect(
        host=os.getenv("ERP_HOST", os.getenv("WAREHOUSE_HOST", "localhost")),
        port=int(os.getenv("ERP_PORT", os.getenv("WAREHOUSE_PORT", "5432"))),
        dbname=os.getenv("ERP_DB", "erp"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse"),
    )


def file_date(path: Path):
    m = FILE_DATE.search(path.name)
    return date.fromisoformat(m.group(1)) if m else None


def upstream_dates(upstream: Path):
    dates = [file_date(p) for p in (upstream / "wms").glob("stock_snapshots_*.parquet")]
    return min(dates), max(dates)


def released_through(landing: Path):
    dates = [file_date(p) for p in (landing / "wms").glob("stock_snapshots_*.parquet")]
    return max(dates) if dates else None


def release_files(upstream: Path, landing: Path, through: date) -> int:
    copied = 0
    for folder in FOLDERS:
        (landing / folder).mkdir(parents=True, exist_ok=True)
        for path in sorted((upstream / folder).glob("*")):
            d = file_date(path)
            target = landing / folder / path.name
            if d and d <= through and not target.exists():
                shutil.copy2(path, target)
                copied += 1
    return copied


def _latest_versions(path: Path, key: str, cutoff: datetime):
    latest = {}
    with path.open() as f:
        for row in csv.DictReader(f):
            if datetime.fromisoformat(row["updated_at"]) <= cutoff:
                cur = latest.get(row[key])
                if cur is None or row["updated_at"] >= cur["updated_at"]:
                    latest[row[key]] = row
    return latest.values()


def replay_erp(upstream: Path, through: date) -> int:
    """Upserts every ERP row to its latest version as of the end of `through`. Unchanged rows are left alone."""
    erp = upstream / "_erp"
    cutoff = datetime.combine(through, time.max)
    conn = erp_connection()
    conn.autocommit = True
    changed = 0
    with conn.cursor() as cur:
        cur.execute(DDL)
        for row in csv.DictReader((erp / "suppliers.csv").open()):
            changed += _upsert(cur, "suppliers", "supplier_id",
                               {**{k: v for k, v in row.items() if k != "valid_from"}, "updated_at": row["valid_from"]})
        for row in csv.DictReader((erp / "items.csv").open()):
            changed += _upsert(cur, "items", "sku",
                               {**{k: v for k, v in row.items() if k != "valid_from"}, "updated_at": row["valid_from"]})
        for row in _latest_versions(erp / "purchase_order_versions.csv", "po_id", cutoff):
            changed += _upsert(cur, "purchase_orders", "po_id", row)
        for row in _latest_versions(erp / "po_line_versions.csv", "po_line_id", cutoff):
            changed += _upsert(cur, "po_lines", "po_line_id", row)
    conn.close()
    return changed


def _upsert(cur, table, key, row):
    cols = list(row)
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != key)
    cur.execute(
        f"insert into {table} ({', '.join(cols)}) values ({', '.join(['%s'] * len(cols))}) "
        f"on conflict ({key}) do update set {updates} where excluded.updated_at > {table}.updated_at",
        [row[c] or None for c in cols],
    )
    return cur.rowcount


def reset_erp():
    conn = erp_connection()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("drop table if exists po_lines, purchase_orders, items, suppliers")
    conn.close()


def next_day(landing: Path):
    current = released_through(landing)
    return None if current is None else current + timedelta(days=1)
