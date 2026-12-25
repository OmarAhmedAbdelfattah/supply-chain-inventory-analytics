"""
Entry point for the whole pipeline, used locally and by the Airflow DAGs.

    python -m pipeline unpack
    python -m pipeline bootstrap --through 2026-11-25
    python -m pipeline daily
    python -m pipeline reset
"""

import argparse
import os
import shutil
import subprocess
from datetime import date, datetime
from pathlib import Path

from ingestion.common import warehouse_connection
from ingestion.extract_erp import extract_all
from ingestion.load_files import load_all
from pipeline import replay_upstream as upstream

ROOT = Path(__file__).resolve().parents[1]
UPSTREAM = Path(os.getenv("UPSTREAM_DIR", ROOT / "data" / "upstream"))
ARCHIVE = ROOT / "data" / "upstream.tar.xz"
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
DBT_DIR = ROOT / "dbt"


def run_id(prefix):
    return os.getenv("RUN_ID", f"{prefix}__{datetime.now():%Y%m%dT%H%M%S}")


def dbt(*args, rid):
    env = {**os.environ, "PIPELINE_RUN_ID": rid}
    cmd = ["dbt", *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    print("$", " ".join(cmd), flush=True)
    if subprocess.run(cmd, env=env).returncode != 0:
        raise SystemExit(1)


def ingest(rid):
    totals, failures = load_all(LANDING, rid)
    for source, t in totals.items():
        print(f"  {source}: {t}")
    for table, (rows, watermark) in extract_all(rid).items():
        print(f"  erp.{table}: {rows} rows since {watermark}")
    if failures:
        raise SystemExit(f"{failures} file(s) failed to load")


def unpack(args=None):
    """Extracts the upstream source files (data/upstream.tar.xz) if they are not there yet."""
    import tarfile

    if (UPSTREAM / "wms").exists():
        print(f"upstream files already in {UPSTREAM}")
        return
    UPSTREAM.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(ARCHIVE, "r:xz") as tar:
        tar.extractall(UPSTREAM.parent, filter="data")
    print(f"extracted {ARCHIVE.name} into {UPSTREAM.parent}")


def bootstrap(args):
    rid = run_id("bootstrap")
    unpack()
    print(f"released {upstream.release_files(UPSTREAM, LANDING, args.through)} files through {args.through}")
    print(f"erp rows upserted: {upstream.replay_erp(UPSTREAM, args.through)}")
    ingest(rid)
    if not args.skip_dbt:
        dbt("seed", rid=rid)
        dbt("build", "--full-refresh", "--exclude", "resource_type:seed", rid=rid)


def daily(args):
    rid = run_id("daily")
    day = upstream.next_day(LANDING)
    if day is None:
        raise SystemExit("run the bootstrap first")
    if day > upstream.upstream_dates(UPSTREAM)[1]:
        print("no upstream data left; nothing to do")
        return
    upstream.release_files(UPSTREAM, LANDING, day)
    upstream.replay_erp(UPSTREAM, day)
    print(f"released {day}")
    ingest(rid)
    if not args.skip_dbt:
        dbt("build", "--exclude", "resource_type:seed", rid=rid)


def reset(args):
    if LANDING.exists():
        for child in LANDING.iterdir():
            shutil.rmtree(child) if child.is_dir() else child.unlink()
    conn = warehouse_connection()
    conn.autocommit = True
    with conn.cursor() as cur:
        # the warehouse user can own the system schemas too when it is the database superuser
        cur.execute(
            "select schema_name from information_schema.schemata where schema_owner = current_user "
            "and left(schema_name, 3) <> 'pg_' and schema_name not in ('public', 'information_schema')"
        )
        for (schema,) in cur.fetchall():
            if schema != "public":
                cur.execute(f'drop schema "{schema}" cascade')
    conn.close()
    upstream.reset_erp()
    print("landing files, warehouse schemas and ERP tables removed")


def main():
    parser = argparse.ArgumentParser(prog="python -m pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("unpack", help="extract the upstream source files").set_defaults(func=unpack)
    b = sub.add_parser("bootstrap", help="release history up to a date, load it and build everything")
    b.add_argument("--through", type=date.fromisoformat, required=True)
    b.add_argument("--skip-dbt", action="store_true")
    b.set_defaults(func=bootstrap)
    d = sub.add_parser("daily", help="release the next day, load it and run dbt")
    d.add_argument("--skip-dbt", action="store_true")
    d.set_defaults(func=daily)
    sub.add_parser("reset", help="drop everything the pipeline created").set_defaults(func=reset)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
