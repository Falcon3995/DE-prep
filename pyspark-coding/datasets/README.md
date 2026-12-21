# Shared synthetic fixtures

All data is synthetic. Run make(spark) from sample_data.py. Date strings in tx are converted to DateType. Monetary amounts are integer teaching values, not a financial production schema.

## tx
|id|customer|day|amount|status|
|---|---|---|---|---|
|1|A|2026-01-01|50|OK|
|2|A|2026-01-02|200|OK|
|3|A|2026-01-02|200|CANCELLED|
|4|B|2026-01-01|25|OK|
|5|B|2026-01-03|100|OK|
|6|C|2026-01-03|NULL|OK|

## dim
A East; B West; D North.

## nested, raw, parsed, dirty, updates
See [fixture code](sample_data.py) for exact typed values and JSON. w is the customer window ordered by day and id. No output ordering is assumed unless explicitly requested.
