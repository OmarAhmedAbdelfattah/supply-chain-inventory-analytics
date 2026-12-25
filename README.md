# Supply Chain & Inventory Analytics

Supplier performance, stock-outs and inventory health for a distributor with 3 warehouses (Cairo, Alexandria,
Riyadh), 400 SKUs and 40 suppliers over 12 months. Data comes from three source systems in three shapes: an ERP
database extracted incrementally, daily WMS exports in Parquet and a supplier portal feed in CSV.

The source files ship with the repo (`data/upstream.tar.xz`). They are not from any employer, but they are modelled
on the ERP, WMS and supplier data I worked with, and they carry the problems I dealt with on the job: late and
partial deliveries, a supplier that slips badly for a quarter, stock-outs, a receipt booked to the wrong SKU and
double-scanned receipts.

![Executive](docs/images/executive.png)

## Background

Most of my work has been on the commercial side: sales, customers, pricing. Those questions keep running into the
supply side, because an item that was out of stock is a sale that never shows up in the sales data. I built this
to work through purchasing and inventory end to end: supplier OTIF, sales lost to stock-outs, safety stock, and how
much cash is sitting on the shelf.

---

## Business questions

| Team | Question | Model |
|---|---|---|
| Procurement | Which suppliers deliver on time and in full, month by month? | `rpt_supplier_otif_monthly` |
| Procurement | How long do suppliers really take, and how predictable are they? | `rpt_supplier_lead_time` |
| Commercial | Where do we run out of stock, and how much do we lose? | `rpt_stockouts_monthly` |
| Finance | How fast does stock turn, how many days of stock do we hold, how much cash sits in it? | `rpt_inventory_health` |
| Planning | Which SKUs matter most (ABC) and how predictable is their demand (XYZ)? | `rpt_inventory_health` |
| Planning | What safety stock and reorder point should each SKU have? | `rpt_reorder_recommendations` |
| Data platform | Is every source fresh, complete, and are the known data issues under control? | `obs_pipeline_health`, `dq_issues` |

## Architecture

```mermaid
flowchart LR
    subgraph Upstream
        ERP[(ERP · Postgres 'erp'<br/>suppliers, items, POs, PO lines)]
        WMS[WMS daily exports · Parquet<br/>receipts, stock snapshots, outbound]
        POR[Supplier portal · CSV<br/>shipment confirmations]
    end

    subgraph Ingestion [Python ingestion]
        EX[extract_erp.py<br/>watermark on updated_at, >=]
        LF[load_files.py<br/>checksum · idempotent · schema registry]
    end

    subgraph Warehouse [Postgres · database supply_chain · dbt]
        RAW[raw]
        STG[staging]
        INT[intermediate]
        MARTS[core · suppliers · inventory · quality]
        OBS[observability]
    end

    ERP --> EX --> RAW
    WMS & POR --> LF --> RAW
    RAW --> STG --> INT --> MARTS --> OBS
    RAW -. ingestion log & schema registry .-> OBS
    MARTS --> PBI[Power BI]
    OBS --> PBI

    AF{{Airflow}} -. orchestrates .-> Ingestion
    AF -. orchestrates .-> Warehouse
```

### Airflow DAG `supply_chain_daily`

```
replay_upstream ─► ingest ─┬─ load_files[wms_receipts]          (Parquet) ─┐
                           ├─ load_files[wms_snapshots]         (Parquet)  │
                           ├─ load_files[wms_outbound]          (Parquet)  ├─► dbt_build_staging ─► dbt_build_marts ─► dbt_build_observability ─► health_check
                           ├─ load_files[portal_confirmations]  (CSV)      │
                           └─ extract_erp                       (Postgres)─┘
```

`supply_chain_bootstrap` unpacks the source history (if needed), releases it up to a date and builds everything.
`replay_upstream` stands in for the source systems and is the only task a real deployment would drop.

## Sources

| Source | System | Format | Load pattern | Issues it carries |
|---|---|---|---|---|
| Suppliers, items, purchase orders, PO lines | ERP | Postgres tables (`erp` database) | Incremental extract, `updated_at >= watermark` | POs and lines change status as goods arrive |
| Goods receipts | WMS | Daily Parquet | Checksum-based file loads | Rows re-sent in the next file; double scans; one receipt booked to the wrong SKU |
| Stock snapshots | WMS | Daily Parquet, closing book stock | Same | Book stock goes negative after the wrong booking |
| Outbound shipments | WMS | Daily Parquet | Same | Demand above stock is lost, not backordered |
| Shipment confirmations | Supplier portal | Daily CSV | Same | Expected arrival vs what actually arrives |

## Data model

```mermaid
erDiagram
    dim_suppliers ||--o{ fct_po_lines : ""
    dim_items ||--o{ fct_po_lines : ""
    dim_warehouses ||--o{ fct_po_lines : ""
    dim_items ||--o{ fct_inventory_daily : ""
    dim_warehouses ||--o{ fct_inventory_daily : ""
    dim_date ||--o{ fct_inventory_daily : "stock_date"
    dim_date ||--o{ fct_po_lines : "promised_date"
```

| Layer | Schema | What happens there |
|---|---|---|
| raw | `raw` | Files and ERP extracts as delivered: text columns plus load metadata |
| staging | `staging` | Typing, latest version per key, re-sent rows dropped, double scans flagged. Views |
| intermediate | `intermediate` | Receipt history per PO line, daily stock movement per SKU and warehouse |
| marts | `core`, `suppliers`, `inventory`, `quality` | PO line outcomes, daily inventory, OTIF, lead time, stock-outs, ABC/XYZ, reorder points, detected issues |
| observability | `observability` | Freshness, volume, schema changes, dbt run and test history, health checks |

`fct_inventory_daily` (435,600 rows) is incremental on the snapshot load time; a check rebuilds it from scratch and
compares row by row.

## Definitions

* **On time**: the first receipt arrived on or before the promised date. **In full**: that first receipt was the
  whole ordered quantity. **OTIF**: both.
* **Stock-out day**: closing book stock is zero. **Lost units** on such a day: the SKU's average daily shipments over
  the previous 28 non-stock-out days, minus what still shipped.
* **Safety stock** = z × √(LT × σd² + d² × σLT²), z = 1.65 (95% service level); **reorder point** = d × LT + safety stock,
  from the last 90 days of demand (outside stock-outs) and the supplier's lead times.
* **ABC**: cumulative revenue share (A to 80%, B to 95%). **XYZ**: coefficient of variation of weekly shipments.

## Results (Dec 2025 to Nov 2026)

| | |
|---|---|
| Purchasing | 20,339 PO lines worth $25.6M; 1,292 delivered in two shipments |
| Sales | $37.7M revenue at cost of $25.5M |
| Supplier service | **71.0% OTIF**: 76.0% on time, 93.5% in full |
| Stock-outs | 4,344 SKU-days out of stock; an estimated 3,891 units, **$191k revenue and $66k margin** lost |
| Inventory | $1.32M tied up in stock today, turning about 21 times a year (18-23 days of inventory) |

What the analysis found:

* **SUP-07 slipped for a quarter.** On orders placed in Q3 2026 its lead time went from 4.4 days to **19.7 days**
  against a 5-day promise, and its OTIF fell to zero in August and September. The lead-time report ranks it worst
  that quarter, and it recovers in Q4.
* **Supplier service is uneven.** SUP-28, SUP-17 and SUP-01 deliver OTIF on fewer than half of their lines;
  SUP-24 manages 95.9%. The 30-day OTIF check sits at warn (74.2%).
* **A promotion emptied the shelves.** The 4x demand spike on two SKUs in Alexandria in April shows up as 9
  stock-out days and about 90 lost units.
* **A-items carry the cash.** 95 SKUs make 80% of revenue and hold $0.99M of the $1.32M in stock, but they also turn
  fastest (20.7x a year vs 17.6x for C-items).
* 88 of 1,200 SKU-warehouse positions are at or below their recommended reorder point today.

The figures above were read from the warehouse when this README was written. The dashboard screenshots were taken after a few
more days had loaded, so some totals in them differ slightly (for example 4,349 stock-out days and 95
positions to reorder).

The lost-sales estimate is conservative: demand that was never shipped also lowers the baseline it is measured from.

## Data quality

63 data tests run on every build (97 nodes with models and seeds). The source problems and how the models handle them:

| Issue in the source data | Caught by | Result |
|---|---|---|
| 12 receipts scanned twice under a new id | same PO line and quantity within 120 s | 12 flagged |
| 1,509 receipt rows re-sent in a later file | de-duplicated on receipt id | not counted as issues |
| 3 receipts booked to the wrong SKU | negative book stock until the correction | 3 flagged |
| Partial deliveries | first receipt below the ordered quantity | flagged per PO line |
| SUP-07 slip in Q3 | worst supplier by delay, 10+ days over its own baseline | found, and a test keeps it that way |

A stock-movement identity test (closing stock = previous + received - shipped, for every SKU and day) holds on all
435,600 rows, which is what showed the receipt timestamp bug described in the design decisions.

## Observability

| Model | Shows |
|---|---|
| `obs_source_freshness` | Hours since each source last loaded vs the SLA seed |
| `obs_ingestion_volume` | Rows per file source and day vs the trailing 7-day average |
| `obs_schema_changes` | New columns after a source's first load |
| `obs_dbt_invocations`, `obs_dbt_model_timings`, `obs_dbt_test_results` | Every dbt run, model duration and test result, from an `on-run-end` hook |
| `obs_pipeline_health` | Freshness, volume, last dbt build, 30-day supplier OTIF and recent data issues as `ok` / `warn` / `error` |

After the bootstrap and three daily runs: 16 checks ok, and 1 warn for supplier OTIF over the last 30 days (74.2%,
below the 80% target).

## Dashboards

**Built for:** the supply chain and warehouse operations team. Dense pages with many KPIs and supplier-level tables for daily follow-up. Every page has the same header: report name, buttons to move between pages, and the date the data runs to.

Power BI report in [powerbi/SupplyChain.pbix](powerbi/SupplyChain.pbix), import mode on the `supply_chain` database.

| Page | What it answers |
|---|---|
| Executive | OTIF, lost revenue, working capital, turnover; monthly OTIF and stock-out trend |
| Supplier Scorecard | OTIF and lead time by supplier and month, lead-time variability, the SUP-07 slip |
| Inventory Health | Working capital by ABC class, days of inventory, ABC/XYZ matrix, reorder recommendations |
| Stock-outs (lost sales) | Stock-out days and lost revenue by SKU, warehouse and month |
| Pipeline Health | Status board, freshness vs SLA, volume vs 7-day average, dbt runs, detected data issues |

Screenshots (exported from Power BI Desktop):

**Supplier scorecard**

![Supplier scorecard](docs/images/supplier_scorecard.png)

**Inventory health**

![Inventory health](docs/images/inventory_health.png)

**Stock-outs and lost sales**

![Stock-outs and lost sales](docs/images/stockouts_and_lost_sales.png)

**Pipeline health**

![Pipeline health](docs/images/pipeline_health.png)

## Limitations and next steps

- One year of data, so year-over-year seasonality is not visible.
- Lost sales are estimated from a demand baseline. Nobody records the customer who walked away.
- Safety stock uses the standard formula with demand and lead-time variability. That works for steady items and
  understates what lumpy (Z) items need.

Next steps:

- Feed the reorder point from a proper demand forecast per SKU and warehouse instead of trailing demand.
- Recommend transfers between warehouses before raising a new purchase order.
- A monthly supplier scorecard sent to purchasing, with OTIF and lead-time trend per supplier.

## Running it

### With Docker (recommended)

```bash
cp .env.example .env            # Windows PowerShell: copy .env.example .env
docker compose up -d --build
```

* Airflow: http://localhost:8080 (admin / admin)
* Postgres: `localhost:5432`, database `supply_chain` (warehouse / warehouse); the ERP source is database `erp`

Trigger **`supply_chain_bootstrap`** once (unpacks the source files and loads them through 2026-11-25), then unpause
**`supply_chain_daily`** or trigger it by hand: each run releases one more day.

### Without Docker

Requirements: Python 3.12, Postgres 16 with a `supply_chain` and an `erp` database (credentials in `.env.example`).

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pipeline bootstrap --through 2026-11-25
python -m pipeline daily                             # repeat to move forward one day
```

Other commands: `python -m pipeline reset`, `make lint`, `make test`, `make docs`.

## Repository layout

```
data/upstream.tar.xz  source files for Dec 2025 to Nov 2026 (WMS, supplier portal, ERP tables)
ingestion/          ERP incremental extract; Parquet/CSV loader with checksum, ingestion log, schema registry
pipeline/           CLI (unpack, bootstrap, daily, reset) and the day-by-day release of the source files
airflow/            Dockerfile and DAGs
dbt/
  models/staging/         erp, wms, portal, ops
  models/intermediate/    receipts per PO line, daily stock movement
  models/marts/           core, suppliers, inventory, quality
  models/observability/   pipeline health
  tests/                  integrity and business-rule tests
scripts/            incremental vs full-refresh check, health printout
docs/               design decisions
powerbi/            Power BI report (.pbix)
```

## Stack

Python · Postgres 16 · dbt-core 1.9 · Apache Airflow 2.10 · Docker Compose · GitHub Actions · SQLFluff · Power BI
