# Design decisions

Notes on the choices behind the project, and on the problems found while building it.

## Ingestion

### ERP extract: watermark with `>=`
PO headers and lines are extracted with `updated_at >= last watermark`, where the watermark is the highest
`updated_at` already in raw. With `>`, a row updated in the same instant as the previous extract but
committed after it would be lost. `>=` re-reads the boundary rows and staging keeps the latest version per
key. The ERP lives in its own database on the warehouse server, so the extract crosses a real connection
boundary.

### Re-sent rows vs double scans
Two kinds of repeated receipts look alike and mean different things:

* the same receipt id in a later file is delivery noise; staging keeps the first copy (1,509 rows dropped),
* the same physical receipt scanned twice gets a new id; it has the same PO line and quantity within seconds.
  Staging flags it (`is_duplicate_scan`, 120-second window), the marts ignore it, `dq_issues` lists it.

Counting double scans would inflate received quantities and flip lines to "in full".

### pyarrow pinned to 19.0.1
Same lesson as the payments project: Airflow's constraints pin pyarrow 19.0.0, which cannot read Parquet
files with size statistics. The image pins 19.0.1.

## Modelling

### OTIF on the first receipt
On time is judged on the first receipt, in full on whether that first receipt was the whole quantity. A
line completed by a second shipment after the promised date is on time but not in full. Judging on the
last receipt instead would make every partial delivery look late and hide the difference between "slow"
and "short". Open lines count only once their promised date has passed.

### Lost sales from a demand baseline
Lost units on a stock-out day = average daily shipments over the previous 28 non-stock-out days minus what
still shipped. Stock-out days are excluded from the baseline; otherwise every stock-out would lower the
estimate of the next. It stays conservative because demand that was never shipped never enters the
baseline.

### Safety stock with both kinds of variability
`SS = z · √(LT · σd² + d² · σLT²)` covers demand and lead-time variability together. Using demand
variability alone understates the buffer exactly for the suppliers that need it most; SUP-07's quarter
shows why.

### XYZ on weekly demand across warehouses
The coefficient of variation is computed on weekly shipments summed over the three warehouses. At that
grain demand is smooth for almost every SKU (394 X, 6 Y). The intermittent SKUs are intermittent per
warehouse and per day. A warehouse-level daily CV would push them into Z, but it would also
call normal day-to-day noise "unpredictable". Weekly demand is the grain replenishment is planned on, so that
is the grain the classification uses.

### Incremental inventory fact
`fct_inventory_daily` is incremental on the latest snapshot load time (`delete+insert` on date, warehouse,
SKU). The 28-day baseline window is computed before the incremental filter, so a reloaded day gets the same
baseline as in a full rebuild. `scripts/check_incremental_matches_full.py` confirms it: 435,600 rows on both
sides, 0 differing.

## Operations

### Reset and system schemas
`python -m pipeline reset` dropped every schema owned by the warehouse user. With the official Postgres image
that user is the superuser and also owns `pg_toast` and `information_schema`, so the reset failed. It now
skips system schemas.

### Health check thresholds
Freshness and volume follow the reference project. Two domain checks are added: supplier OTIF over the last
30 days (warn below 80%, error below 60%) and data issues seen in the last week of data. Past issues stay
visible in `dq_issues` without keeping the status board amber forever.
