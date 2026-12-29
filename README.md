# Cloud-Based Parallel Data Processing Service (Apache Spark)

A cloud-based data analytics service where users upload datasets (CSV / JSON / Parquet),
inspect and prepare them, and launch **Apache Spark / PySpark** analytics and machine-learning
tasks. Spark runs on a cloud cluster, the outputs are stored in cloud storage, and a
Streamlit web UI lets the user monitor jobs, view results and download outputs.

Course: **Cloud and Distributed Systems (SICT 4313)** — Islamic University of Gaza.

---

## 1. Features (mapped to the project requirements)

| Requirement | Implementation |
|---|---|
| **2.1 Dataset upload & validation** | Streamlit uploader for CSV / JSON / Parquet; a Spark `inspect` job validates the file and shows row count, columns, types, missing values, distinct counts and a preview |
| **2.2 Cloud storage & job execution** | Datasets are stored in cloud object storage (`raw/`, `prepared/`, `results/`, `models/`). Every Spark job reads the dataset from that storage and writes its outputs back to it |
| **2.3 Job monitoring & history** | SQLite metadata store records every job: `queued → running → completed / failed`, submit/start/finish timestamps, error message (tail of the Spark driver log), parameters; UI has a Jobs & History page |
| **2.4 Data preparation** | Spark job computes **≥ 5 measures**: rows, columns, data types, missing count/%, distinct count, min, max, mean, median, stddev, dataset size. Applies **≥ 2 operations**: normalize column names, filter rows by range, fill missing values (median / "Unknown"), drop rows with missing values, drop duplicates, derive features (hour, day_of_week, is_weekend, duration_min, tipped, tip_pct, speed_mph). Prepared data is saved as Parquet and summarised |
| **2.5 Spark analytics & ML** | Four Spark tasks: 1) **supervised** Random Forest classification (`tipped`) or Linear Regression for continuous targets; 2) **unsupervised** K-Means clustering; 3) **FP-Growth** association rules over discretized trip baskets; 4) **time-based aggregation** (trips per hour, per day, weekday × hour heatmap). Results are shown in the UI and saved to cloud storage (JSON + CSV + model) |
| **4 User interface** | Streamlit app: Upload & Inspect, Prepare, Analytics, Jobs & History, Results (charts, tables, artifact downloads) |
| **5 Extra** | Python + PySpark, Spark runs on the cloud platform, outputs in cloud storage |

---

## 2. Architecture

```
[User Browser]
   │ upload / choose task / view results
   ▼
[Streamlit UI]  ──►  [Backend (app/backend.py)]
                         │ 1. upload bytes
                         ▼
                 [Cloud Object Storage]   raw/  prepared/  results/  models/
                         │ 2. job record (queued)
                         ▼
                 [Metadata DB: datasets, jobs]
                         │ 3. submit Spark job (cloud runner)
                         ▼
                 [Spark cluster on the cloud]
                  Driver + Executors
                    ├─ read dataset from cloud storage
                    ├─ compute profile / prepare / ML / aggregation
                    └─ write summary.json + outputs to cloud storage
                         │ 4. status + summary
                         ▼
                 [UI: Jobs & History, Results]
```

**Data flow:** Upload → inspect → prepare (profile + cleaning + derived features → prepared Parquet)
→ analytics/ML tasks read prepared data → outputs saved in cloud storage → UI shows status,
history, result tables/charts and lets the user download artifacts.

---

## 3. Repository structure

```
cloud-spark-analytics/
├── app/
│   ├── backend.py          # metadata DB, local storage, job submission + monitoring
│   ├── streamlit_app.py    # the web interface (5 pages)
│   └── cloud.py            # cloud storage + cloud runner adapters (added at deployment)
├── spark_jobs/
│   ├── common.py           # shared Spark helpers (IO, profile, JSON/CSV writers)
│   ├── inspect_dataset.py  # inspect: schema, rows, size, preview
│   ├── prepare.py          # profile (>=5 measures) + cleaning operations + prepared Parquet
│   ├── task_classification.py  # supervised: Random Forest / Linear Regression
│   ├── task_kmeans.py      # unsupervised: K-Means + silhouette + cluster profiles
│   ├── task_fpgrowth.py    # association rules (FP-Growth)
│   └── task_timeagg.py     # time-based aggregation + heatmap
├── scripts/
│   ├── download_taxi_data.py   # download NYC TLC yellow taxi monthly Parquet
│   └── local_smoke_test.py     # end-to-end backend test on a small sample
├── data/                   # local store + SQLite DB (git-ignored)
├── requirements.txt
└── README.md
```

Every Spark job uses the same CLI contract so the same code runs locally and on any cloud:

```
python spark_jobs/<job>.py --input <path> --format <parquet|csv|json> --output <dir> --params '<json>'
```

and writes `summary.json` inside `--output` using the Hadoop File System API, which makes it
portable across local disk, `gs://`, `s3://`, HDFS and Databricks Volumes.

---

## 4. Dataset

**NYC TLC Yellow Taxi Trip Records** (public open data)
- Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Files: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet` … `2025-06.parquet`
- 6 monthly Parquet files, ~408 MB total, ~21 million rows, 20 columns
- Columns include: `VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`,
  `trip_distance`, `RatecodeID`, `store_and_fwd_flag`, `PULocationID`, `DOLocationID`, `payment_type`,
  `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`,
  `total_amount`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee`

Download:
```
python scripts/download_taxi_data.py --months 2025-01 2025-02 2025-03 2025-04 2025-05 2025-06
```

The four analytics tasks are adapted to this dataset:
- **Supervised:** predict `tipped` (`tip_amount > 0`) with a Random Forest (features such as trip
  distance, fare, duration, hour, day of week, payment type, zones, tolls; tip-amount columns are
  excluded to avoid leakage).
- **Unsupervised:** K-Means over `trip_distance`, `fare_amount`, `tip_amount`, `duration_min`,
  `passenger_count`, `tolls_amount` (scaled) → trip segments.
- **FP-Growth:** each trip becomes a basket of discretized attributes (`dist=short|medium|long`,
  `time=night|morning|afternoon|evening`, `day=weekday|weekend`, `pax=1|2|3plus`,
  `pay=card|cash|other`, `tip=yes|no`, `fare=low|mid|high`) → association rules.
- **Time-based aggregation:** trips per hour (0–23), trips per day, weekday × hour heatmap.

The service is generic: any uploaded CSV/JSON/Parquet can be inspected and prepared; the Spark
tasks auto-detect columns and fall back to generic behaviour (e.g., generic FP-Growth baskets from
low-cardinality string columns, regression when the target is continuous).

---

## 5. Running locally (development)

Requirements: Python 3.11, Java 17, PySpark 3.5.10, Streamlit.

```powershell
pip install -r requirements.txt
python scripts/local_smoke_test.py        # tests the backend + all Spark jobs on a sample
streamlit run app/streamlit_app.py        # opens http://localhost:8501
```

Local settings (can be changed with environment variables):
- `APP_DATA_DIR` – app data directory (default `./data`), `STORE_DIR` for the object-store root,
  `APP_DB` for the SQLite DB.
- Local Spark jobs run with `spark-submit`-style subprocesses (`spark_jobs/*.py`). On this Windows
  machine, `app/backend.py` launches Spark inside WSL because the native Hadoop DLL is blocked by
  the system's Application Control policy.

Use the app:
1. **Upload & Inspect** – upload the dataset; the inspect job runs automatically and shows schema/preview.
2. **Prepare** – select cleaning operations (defaults cover the taxi dataset) → run the preparation job;
   review the data profile (measures), operation log and prepared preview.
3. **Analytics** – run the four Spark tasks with parameters.
4. **Jobs & History** – statuses, timestamps, parameters and error messages for every job.
5. **Results** – metrics, confusion matrix, feature importance, cluster profiles, rules, charts,
   artifact list and downloads.

---

## 6. Cloud deployment (DigitalOcean)

**Platform: DigitalOcean** (region: Frankfurt `fra1`)

| Component | Implementation |
|---|---|
| **Compute** | Droplets `s-2vcpu-4gb` (Ubuntu 24.04, 2 vCPU, 4 GB RAM, 80 GB SSD): 1 master + 8 Spark worker droplets |
| **Spark** | Apache Spark 3.5.10 Standalone (`spark://10.114.0.2:7077`); master hosts the Spark Master, Spark driver and the Streamlit app; worker droplets run Spark workers (2 cores / 3 GB each) |
| **Cloud storage** | DigitalOcean **Spaces** bucket `spark-cloud-52b7d544` (S3-compatible, endpoint `https://fra1.digitaloceanspaces.com`): `s3a://spark-cloud-52b7d544/raw/…`, `…/results/<job_id>/` (summary, model, prepared Parquet, CSV/JSON artifacts) |
| **Metadata DB** | SQLite on the master droplet (`datasets`, `jobs`) |
| **App hosting** | Streamlit service (`sparkapp.service`, systemd) on the master: **http://165.227.143.95:8501** |
| **S3 connector** | `hadoop-aws-3.3.4` + `aws-java-sdk-bundle-1.12.262` in `/opt/spark/jars`, S3A settings in `spark-defaults.conf` |

**Automated provisioning (code in `scripts/` and `deploy/`):**
- `scripts/do_setup.py` – registers the SSH key, creates the Spaces key + bucket
- `scripts/do_deploy.py` – creates droplets with cloud-init (`deploy/spark_bootstrap.sh` installs Java 17 +
  Spark 3.5.10 + S3A jars, configures `spark-env.sh`/`spark-defaults.conf`, starts master/worker, enables ufw),
  deploys the app (`/opt/sparkapp`), systemd service and `.env`
- `scripts/upload_to_spaces.py` – uploads the 6 monthly NYC TLC Parquet files from the local machine to Spaces
- `scripts/seed_dataset.py` – registers the dataset and runs the inspect + prepare jobs through the backend
- `scripts/run_tasks.py` – runs the four analytics/ML tasks on the prepared dataset
- `scripts/do_benchmark.py` + `scripts/bench_runner.py` – performance evaluation (toggles worker daemons
  to get 1 / 2 / 4 / 8 workers, times `spark-submit` runs, computes speedup/efficiency)

**Job execution flow (cloud):** UI → `backend.submit_job` → `spark-submit --master spark://10.114.0.2:7077
/opt/sparkapp/spark_jobs/<task>.py --input s3a://… --output s3a://… --params …` → watch thread waits for the
process, reads `summary.json` from Spaces and updates the job row (`queued → running → completed/failed`) →
UI shows status, results and downloadable artifacts from Spaces.

**Running service:** master + 2 Spark workers remain online: **http://165.227.143.95:8501**

### Dataset source
NYC TLC Yellow Taxi Trip Records 2025 (Jan–Jun): https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
6 Parquet files, 408,199,712 bytes (389.3 MB), **24,083,384 rows × 20 columns**.
After preparation: 22,215,524 rows (1,867,860 invalid/duplicate rows removed).

## 7. Performance evaluation (results)

Two Spark tasks were benchmarked on the same prepared dataset (22.2M rows in Spaces) with the same parameters for
1, 2, 4 and 8 worker Droplets, **3 runs per configuration** (measured wall-clock time of the Spark job, spark-submit to
completion). K-Means used k=4, maxIter=12 and a 4,000,000-row sample drawn by Spark from the full dataset;
the classification used numTrees=50, maxDepth=6, max_rows=300,000.
Full results are in `docs/benchmark/` (`summary.json`, `runs_*.json`, `table_*.csv/.md`).

| Task | Workers | Runs | Mean (s) | Median (s) | Speedup (mean) | Efficiency (mean) |
|---|---|---|---|---|---|---|
| K-Means | 1 | 3 | 154.73 | 153.41 | 1.00 | 1.00 |
| K-Means | 2 | 3 | 140.46 | 143.79 | 1.10 | 0.55 |
| K-Means | 4 | 3 | 123.78 | 122.06 | 1.25 | 0.31 |
| K-Means | 8 | 3 | 118.64 | 119.30 | 1.30 | 0.16 |
| Classification | 1 | 3 | 143.38 | 144.30 | 1.00 | 1.00 |
| Classification | 2 | 3 | 138.62 | 138.30 | 1.03 | 0.52 |
| Classification | 4 | 3 | 120.86 | 119.60 | 1.19 | 0.30 |
| Classification | 8 | 3 | 115.42 | 113.99 | 1.24 | 0.16 |

**Discussion.** Execution time decreases with the number of workers, but speedup is far from linear. The jobs are
dominated by fixed/partly-serial costs — Spark job start-up, reading the 389 MB Parquet dataset from object storage,
a distributed sampling pass, shuffle/synchronization between K-Means iterations and writing results back to Spaces
(Amdahl's law) — while the parallel fraction is small for this dataset. On 8 workers the speedup is 1.30× for K-Means
and 1.24× for classification (efficiency 0.16 on 8 workers). Larger per-node workloads (e.g., the full 22.2M-row
K-Means without the 4M sample, which took ~143 s on 8 workers during functional testing) amortise these overheads and
achieve much better scaling.

Figures: `docs/figures/benchmark_time_speedup.png`, `docs/figures/benchmark_efficiency.png`.
Report: `docs/SICT4313_Project_Report.docx`. Demo video script: `docs/DEMO_VIDEO_SCRIPT.md`.
Screenshots: `docs/screenshots/`.
