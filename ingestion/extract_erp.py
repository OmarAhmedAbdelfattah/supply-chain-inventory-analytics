"""
Incremental extract of the ERP tables into raw, watermarked on updated_at.

The watermark is the highest updated_at already in raw. Rows are read with `>=`, not `>`: a row updated
in the same instant as the last extract but committed after it would otherwise be lost for good. The
boundary rows are read twice and staging keeps one row per key and updated_at.
"""

import csv
import io

from psycopg2 import sql

from ingestion.common import LoadLog, copy_rows, ensure_metadata_tables, ensure_text_table, register_fields, \
    warehouse_connection
from pipeline.replay_upstream import erp_connection

TABLES = ["suppliers", "items", "purchase_orders", "po_lines"]


def extract_table(wh, table, run_id):
    raw_table = f"erp_{table}"
    with wh.cursor() as cur:
        ensure_metadata_tables(cur)
        cur.execute("select to_regclass(%s)", (f"raw.{raw_table}",))
        watermark = None
        if cur.fetchone()[0]:
            cur.execute(sql.SQL("select max(updated_at::timestamp) from raw.{}").format(sql.Identifier(raw_table)))
            watermark = cur.fetchone()[0]
    wh.commit()

    src = erp_connection()
    with src.cursor() as cur:
        if watermark is None:
            cur.execute(sql.SQL("select * from {} order by updated_at").format(sql.Identifier(table)))
        else:
            cur.execute(sql.SQL("select * from {} where updated_at >= %s order by updated_at").format(sql.Identifier(table)),
                        (watermark,))
        columns = [d[0] for d in cur.description]
        rows = cur.fetchall()
    src.close()

    name = f"erp.{table}@{watermark.isoformat() if watermark else 'initial'}"
    log = LoadLog(run_id, f"erp_{table}", "postgres", f"raw.{raw_table}", name, None, None)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    meta = [name, "", log.started_at.isoformat(), log.load_id]
    for r in rows:
        writer.writerow(["" if v is None else str(v) for v in r] + meta)
    try:
        with wh.cursor() as cur:
            ensure_text_table(cur, raw_table, columns)
            added = register_fields(cur, f"erp_{table}", columns, name)
            buffer.seek(0)
            copy_rows(cur, wh, raw_table, columns, buffer)
            log.write(cur, "success", rows=len(rows), columns_added=added)
        wh.commit()
    except Exception as exc:
        wh.rollback()
        with wh.cursor() as cur:
            log.write(cur, "failed", error=str(exc))
        wh.commit()
        raise
    return len(rows), watermark


def extract_all(run_id):
    wh = warehouse_connection()
    out = {t: extract_table(wh, t, run_id) for t in TABLES}
    wh.close()
    return out
