# Module 7 — NYC Taxi Data Engineering

Two assignments that turn sample NYC yellow-taxi trips into a star schema and an orchestrated Azure pipeline.

**Assignment 1** cleans the trips in a Databricks notebook and writes a dimensional model to ADLS. **Assignment 2** pulls trip data over HTTP with Azure Data Factory, filters and aggregates it in a mapping data flow, and hands the Parquet to a second Databricks notebook for a short summary.

Both assignments write into the same storage account and container.

## Repository layout

```text
Module7/
├── Assignment-1/
│   ├── Assignement1.ipynb          # Databricks ETL notebook (star schema)
│   ├── Assignement1 (1).html       # HTML export of that notebook
│   └── screenshots/                # Databricks volume + gold Parquet in ADLS
└── Assignment-2/
    ├── cp-project-adf.txt          # Published pipeline JSON for pl_nyc_taxi_etl
    ├── Analyze processed taxi.py   # Notebook called by the Databricks activity
    └── Screenshots/                # Factory, data flow, runs, trigger, Parquet
```

## Azure resources

Everything lives in resource group **`cp-rg`**, region **Central India** (7 successful deployments).

| Resource | Type | Role |
| --- | --- | --- |
| `cp-dw` | Data Factory (V2) | Orchestrates `pl_nyc_taxi_etl` |
| `cp_ws` | Azure Databricks | Runs both notebooks |
| `cpsamodule7` | Storage account | ADLS Gen2 account |
| `cpc` | Blob container | Raw, processed, and gold folders |

Databricks workspace catalog used by Assignment 1: `cp_ws_7405617220426164`, schema `default`, volume `cp-volume`.

### Linked services (`cp-dw`)

| Name | Type | Used for |
| --- | --- | --- |
| `ls_http_nyc_opendata` | HTTP | NYC open-data source (1 related item) |
| `ls_adls_cpc` | Azure Data Lake Storage Gen2 | Raw CSV and processed Parquet (2 related items) |
| `AzureDatabricks1` | Azure Databricks | Notebook activity |

Integration runtime for the successful run: **AutoResolveIntegrationRuntime (Central India)**.

---

## Assignment 1 — star schema on Databricks

Notebook: [`Assignment-1/Assignement1.ipynb`](Assignment-1/Assignement1.ipynb)

**Flow:** raw ingest → clean, cast, and filter → daily vendor aggregate → dimensional model → partitioned Parquet.

### Inputs and output

| Widget | Default path |
| --- | --- |
| `raw_trips_path` | `/Volumes/cp_ws_7405617220426164/default/cp-volume/sample_taxi_data.csv` (66.95 KB) |
| `zone_lookup_path` | `/Volumes/cp_ws_7405617220426164/default/cp-volume/sample_taxi_zone_lookup.csv` (9.21 KB) |
| `output_path` | `abfss://cpc@cpsamodule7.dfs.core.windows.net/gold` |

The volume screenshot shows both CSVs uploaded under `cp-volume`.

### Cleaning rules

The notebook reads 610 trip rows with an explicit schema (timestamps, doubles, then integer casts for vendor, passenger count, rate code, locations, and payment type) and 263 zone-lookup rows.

A row is kept only when:

- it is not a duplicate
- `VendorID` and both pickup and dropoff timestamps are present
- dropoff is after pickup
- `passenger_count` is between 1 and 6
- `trip_distance` and `fare_amount` are present and greater than 0

**Result from the notebook run:** 610 rows in, **555 rows** after cleaning. `trip_date` is the date of `tpep_pickup_datetime`.

### Star schema

| Table | Grain / keys | Notes |
| --- | --- | --- |
| `fact_trips` | one cleaned trip | `vendor_key`, `date_key`, pickup and dropoff location keys, `payment_type_key`, passenger count, distance, fare, tip, tolls, total |
| `dim_date` | one pickup date | `date_key` (`yyyyMMdd`), day name, month, year, weekend flag (Sunday or Saturday) |
| `dim_vendor` | vendor 1 and 2 | Creative Mobile Technologies, LLC and VeriFone Inc. |
| `dim_payment_type` | payment types 1–6 | Credit card, Cash, No charge, Dispute, Unknown, Voided trip |
| `dim_location` | TLC zone | Renamed from the zone lookup (`location_key`, borough, zone, service zone) |
| `agg_rides_per_vendor_day` | vendor + day | `total_rides`, `total_fare`, `avg_trip_distance` |

`fact_trips` is written with `partitionBy("date_key")`. The other tables and the aggregate are written as overwrite Parquet under `gold/`.

### What the screenshots show

![Source CSVs in the Databricks volume](Assignment-1/screenshots/Dataset%20upload%20in%20databricks.png)

*Catalog Explorer, volume `cp-volume`: `sample_taxi_data.csv` and `sample_taxi_zone_lookup.csv`.*

![Gold folders in container cpc](Assignment-1/screenshots/dimensional%20model%20with%20fact%20and%20dimension%20tables%20in%20cloud%20bucket.png)

*`cpc/gold` on 11 Aug 2026: `agg_rides_per_vendor_day`, `dim_date`, `dim_location`, `dim_payment_type`, `dim_vendor`, `fact_trips`.*

![fact_trips partitioned by date_key](Assignment-1/screenshots/fact%20table%20partitioned%20by%20date.png)

*`cpc/gold/fact_trips`: 32 items, Hive-style `date_key=...` folders (17 Aug 2026, 2:44 PM).*

![Aggregated Parquet](Assignment-1/screenshots/final_aggregated_date.png)

*`cpc/gold/agg_rides_per_vendor_day`: Spark commit files plus one Snappy Parquet part (3.08 KiB, 17 Aug 2026, 2:25 PM).*

---

## Assignment 2 — ADF pipeline `pl_nyc_taxi_etl`

Published definition: [`Assignment-2/cp-project-adf.txt`](Assignment-2/cp-project-adf.txt)  
Last publish time in that JSON: **11 Aug 2026, 07:03 UTC**.

The factory also lists three datasets and one data flow:

| Artifact | Kind |
| --- | --- |
| `ds_nyc_taxi_api` | HTTP delimited text. Parameter `sourceURL`. |
| `ds_raw_taxi_csv` | ADLS delimited text sink for the copy. |
| `ds_processed_taxi_parquet` | ADLS Parquet sink for the data flow. |
| `df_filter_aggregate` | Mapping data flow. |

### Pipeline parameters

| Parameter | Type | Default |
| --- | --- | --- |
| `sourceURL` | string | set at run time |
| `filterThreshold` | int | `0` |

The copy activity passes `sourceURL` into `ds_nyc_taxi_api`. The data-flow activity passes `filterThreshold` into `df_filter_aggregate`.

### Activities

```mermaid
flowchart LR
    A["Copy API to raw<br/>HTTP GET to ADLS CSV"] --> B["Filter and aggregate<br/>df_filter_aggregate"]
    B --> C["Analyze parquet in Databricks<br/>Analyze processed taxi"]
```

Each activity waits for the previous one to succeed. Timeout on each is 12 hours. Compute for the data flow is **General, 8 cores**. Trace level is Fine.

1. **Copy API to raw**  
   Delimited-text source over HTTP GET, delimited-text sink on ADLS (`quoteAllText`, `.txt` extension). Tabular translator with type conversion.

2. **Filter and aggregate** (`df_filter_aggregate`)  
   Four transformations on the canvas:

   | Step | What it does |
   | --- | --- |
   | `SourceRaw` | Reads `ds_raw_taxi_csv` |
   | `FilterFares` | Keeps rows where `fare_amount` is above `filterThreshold` (default 0) |
   | `AggregateByVendorDay` | Groups by `VendorID` and `trip_date`. Outputs `total_rides`, `total_fare`, `avg_trip_distance` |
   | `SinkProcessed` | Writes `ds_processed_taxi_parquet` |

3. **Analyze parquet in Databricks**  
   Linked service `AzureDatabricks1`. Notebook path `/Users/ashish.kumar.2932000@gmail.com/Analyze processed taxi`. Base parameter:

   `processed_path = abfss://cpc@cpsamodule7.dfs.core.windows.net/processed`

   The local copy of that notebook is [`Assignment-2/Analyze processed taxi.py`](Assignment-2/Analyze%20processed%20taxi.py). It reads the Parquet, prints the row count, then:

   - sums `total_rides` and `total_fare` and averages `avg_trip_distance` per `VendorID`
   - picks the single row with the highest `total_rides` (busiest day)
   - returns `Analyzed {n} aggregated rows from {path}` to the ADF activity via `dbutils.notebook.exit`

### What the screenshots show

![Resource group cp-rg](Assignment-2/Screenshots/Resourse-group.png)

*`cp-rg`: Data Factory `cp-dw`, Databricks `cp_ws`, storage `cpsamodule7`.*

![Linked services](Assignment-2/Screenshots/Linked_Services.png)

*Three linked services: Databricks, ADLS Gen2, HTTP.*

![Mapping data flow](Assignment-2/Screenshots/data_flow.png)

*`df_filter_aggregate`: SourceRaw → FilterFares → AggregateByVendorDay → SinkProcessed. Parameter `filterThreshold` integer, default 0.*

![Data flow run](Assignment-2/Screenshots/data_flow_Execution.png)

*Data flow status Success. Cluster startup 2 min 28 sec. Four transformations. Sink `SinkProcessed` wrote **67 rows** in 7 seconds (highest stage time 2 s 391 ms).*

![Successful pipeline run](Assignment-2/Screenshots/pipeline_execution.png)

*Pipeline run `2b54396d-6291-45f2-85f1-52c3d10b4d56` on 11 Aug 2026. All three activities succeeded.*

| Activity | Status | Start (local) | Duration |
| --- | --- | --- | --- |
| Copy API to raw | Succeeded | 4:15:12 PM | 20 s |
| Filter and aggregate | Succeeded | 4:15:33 PM | 3 min 13 s |
| Analyze parquet in Databricks | Succeeded | 4:18:46 PM | 39 s |

![Schedule trigger](Assignment-2/Screenshots/Scheduled_trigger.png)

*Schedule trigger `tr_weekly_taxi_etl` attached to `pl_nyc_taxi_etl`, with the two pipeline parameters (`sourceURL`, `filterThreshold`).*

![Trigger and manual runs](Assignment-2/Screenshots/Scheduled_trigger_working.png)

*Runs in the last 24 hours, filtered to the Chennai / Kolkata / Mumbai region view:*

| Start | End | Duration | Trigger | Status | Parameters |
| --- | --- | --- | --- | --- | --- |
| 11 Aug 2026, 5:32:01 PM | 5:36:13 PM | 4 min 13 s | `tr_weekly_taxi_etl` | Succeeded | `001` |
| 11 Aug 2026, 4:15:05 PM | 4:19:26 PM | 4 min 22 s | Manual | Succeeded | `000` |
| 11 Aug 2026, 4:06:44 PM | 4:07:13 PM | 29 s | Manual | Failed | `000` |

The 4:15 PM manual run is the same successful three-activity execution shown above. The earlier manual run failed after 29 seconds. The weekly trigger later completed in 4 min 13 s.

![Processed Parquet in ADLS](Assignment-2/Screenshots/final_analysed_parquet_file.png)

*`cpc/processed`: `_SUCCESS` plus two Snappy Parquet parts (`part-00000-54c12aca-...` and `part-00000-d306b7ed-...`). Those files are what the Databricks notebook reads.*

---

## How the two assignments fit together

Assignment 1 builds the full model (fact, four dimensions, and a vendor-day aggregate) from files already in a Databricks volume, and lands it in `cpc/gold`.

Assignment 2 is the orchestrated path: HTTP → `cpc` raw file → data-flow aggregate in `cpc/processed` → a short Databricks read of that aggregate. The aggregate columns match Assignment 1 (`VendorID`, trip date, `total_rides`, `total_fare`, `avg_trip_distance`). The ADF path stops at that aggregate and a summary; it does not rebuild `fact_trips` or the dimension tables.

| | Assignment 1 | Assignment 2 |
| --- | --- | --- |
| Orchestrator | Databricks notebook | Data Factory `pl_nyc_taxi_etl` |
| Source | Volume CSVs (610 trips, 263 zones) | HTTP dataset `ds_nyc_taxi_api` |
| Transform | PySpark clean + star schema | Mapping data flow filter and group-by |
| Sink | `abfss://cpc@cpsamodule7.dfs.core.windows.net/gold` | `.../processed` Parquet (67 aggregated rows on the captured run) |
| Schedule | Run in the notebook | Weekly trigger `tr_weekly_taxi_etl` |
