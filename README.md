<img width="1316" height="748" alt="Screenshot 2026-12-03 162849" src="https://github.com/user-attachments/assets/9adbf50c-faa6-4602-8e49-a5fc8e8810cd" />
# fabric-nyc-taxi-lakehouse

# NYC Taxi Analytics Lakehouse (Microsoft Fabric)

Medallion pipeline on NYC yellow taxi data (Jul–Sep 2026): Bronze → Silver → Gold → Power BI.

## Architecture
<img width="1224" height="243" alt="Screenshot 2026-12-03 162245" src="https://github.com/user-attachments/assets/3af4c19c-d21f-43bd-9eb5-3f64f9b991a2" />
##Screenshots
<img width="896" height="481" alt="Screenshot 2026-12-03 131634" src="https://github.com/user-attachments/assets/0b3f3224-d9b5-4a22-96c3-9495d5b54764" />
<img width="897" height="347" alt="Screenshot 2026-12-03 131526" src="https://github.com/user-attachments/assets/98601140-3ed4-43a0-9181-15a051092146" />
<img width="1298" height="532" alt="Screenshot 2026-12-03 131427" src="https://github.com/user-attachments/assets/9af853ad-e59b-4ecf-8997-e66236db1276" />
<img width="905" height="452" alt="Screenshot 2026-12-03 130308" src="https://github.com/user-attachments/assets/1bafdb6b-a011-4eb9-bf12-f3fe608d1b27" />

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
