# fabric-nyc-taxi-lakehouse

# NYC Taxi Analytics Lakehouse (Microsoft Fabric)

Medallion pipeline on NYC yellow taxi data (Jul–Sep 2026): Bronze → Silver → Gold → Power BI.

## Architecture
<img width="1224" height="243" alt="Screenshot 2026-12-03 162245" src="https://github.com/user-attachments/assets/3af4c19c-d21f-43bd-9eb5-3f64f9b991a2" />




## What it does
- Data pipeline copies monthly Parquet files and the zone lookup into the Bronze lakehouse.
- PySpark notebook cleans trips into Silver, sending bad rows to a quarantine table with a reason, and writes an audit row per run.
- Gold notebook builds a star schema with an SCD Type 2 zone dimension.
- Power BI report on a semantic model (relationships and measures).

## Results
| Month | Rows read | Silver | Rejected |
|---|---|---|---|
| 2026-07 | 3,530,109 | 3,347,670 | 182,439 |
| 2026-08 | 3,336,716 | 3,164,703 | 172,013 |
| 2026-09 | 3,876,044 | 3,668,563 | 207,481 |

Reruns replace one month, so counts stay identical (tested).


## Testing
- Rerun safety, SCD Type 2 history test, failure test (`p_month` = 2099-01).
- Partition pruning check with `explain()`.

## Limitations
- No unique trip ID, so duplicates are exact matches across 11 columns.
- Distance <= 0 rule is strict. Runtimes at this size were similar with or without pruning.

## Screenshots
[pipeline run, counts, SCD history, failure test, report]
