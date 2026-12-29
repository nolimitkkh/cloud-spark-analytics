# Demo Video Script (5–7 minutes)

App link: **http://165.227.143.95:8501**
Spark Master UI (cloud): http://165.227.143.95:8080 (open during the recording if the job is running; otherwise show `docs/screenshots/01_spark_master_running.png`)
GitHub: **https://github.com/nolimitkkh/cloud-spark-analytics**

Tip: record with the browser window at ~1500 px wide, 1080p. Do a quick dry run first. Speak slowly and clearly; the video is worth part of the grade.

| Time | Screen / action | What to say |
|---|---|---|
| 0:00–0:30 | Title slide / README on GitHub | "Hello, this is our Cloud-Based Parallel Data Processing Service for SICT 4313. It lets a user upload datasets, prepare them and run Apache Spark analytics and ML tasks, with Spark running on a DigitalOcean cluster and all data stored in DigitalOcean Spaces." |
| 0:30–1:15 | Architecture figure (`docs/figures/architecture.png`) | Explain the 3 tiers: Streamlit UI on the master Droplet (port 8501), backend with SQLite metadata DB, DigitalOcean Spaces (raw / results / prepared), Spark 3.5.10 Standalone cluster (1 master + 8 worker Droplets). Flow: upload → Spaces → spark-submit → workers → results in Spaces → UI. |
| 1:15–2:00 | **Upload & Inspect** page (dataset already selected: NYC TLC Yellow Taxi 2025 H1) | "The dataset is 24 million rows, 20 columns, 389 MB of Parquet stored in Spaces (s3a://spark-cloud-52b7d544/raw/...)." Point at the inspection job (completed), the rows/columns/size cards, schema & column profile table (nulls, distinct counts), preview. Mention you can upload CSV/JSON/Parquet. |
| 2:00–2:50 | **Prepare** page | Show the operations: normalize names, range filters, fill missing, drop duplicates, derive features (hour, day_of_week, tipped, tip_pct, duration_min, speed_mph). Point at the latest preparation job summary: 24,083,384 → 22,215,524 rows (1,867,860 removed), the data profile table (≥5 measures: rows, cols, types, missing, distinct, min/max/mean/median/stddev), the operations log with rows removed, and the prepared preview. |
| 2:50–3:30 | **Jobs & History** page | "Every job is recorded: queued → running → completed / failed, with timestamps, duration and the error message." Point at the list (inspect, prepare, 4 tasks) and the failed classification attempt with its Spark error message from the earlier run — shows monitoring works. |
| 3:30–4:40 | **Analytics** page | Show the four task forms briefly. Scroll results: supervised Random Forest (accuracy 0.955, F1 0.954, AUC 0.945, confusion matrix, payment_type most important feature); K-Means (k=4, silhouette 0.658, cluster profiles: short/medium/long/outlier trips); FP-Growth (3,349 rules, e.g. cash+weekend+single passenger ⇒ no tip); time aggregation (peak at 18:00, daily trips). Mention results are saved in `s3a://spark-cloud-52b7d544/results/<job_id>/`. |
| 4:40–5:20 | **Results** page | Pick one completed job (e.g., classification or K-Means): show metrics/tables and the "Output artifacts in cloud storage" section with download buttons (summary.json, CSV files). Show the artifact list. |
| 5:20–6:10 | Spark Master UI (http://165.227.143.95:8080 or the screenshot) + benchmark chart (`docs/figures/benchmark_time_speedup.png`) | "On the cloud cluster, the Spark Master runs at spark://10.114.0.2:7077; the UI shows the worker Droplets, the running application and the completed jobs (e.g., data-preparation 5.2 min, K-Means 2.3 min, classification 1.6 min)." Then show the benchmark table/chart: K-Means and classification on 1, 2, 4, 8 workers, three runs each, speedup T1/Tn and efficiency speedup/n. Mention sub-linear speedup due to start-up, shuffle and serial parts (Amdahl's law) — numbers are in the report. |
| 6:10–7:00 | Optional: show one Spark job being submitted live from the Analytics page (e.g., time aggregation with a click) and the Jobs page updating from running to completed. Then GitHub repo with the code and README. | "The source code, Spark jobs, provisioning scripts and report are on GitHub (link in the report). Thank you." |

**Before recording checklist**
- App responds: open http://165.227.143.95:8501
- Selected dataset: NYC TLC Yellow Taxi 2025 H1 (prepared ✓)
- Spark Master UI reachable: http://165.227.143.95:8080
- Close unrelated tabs/notifications; record 1080p; keep the video between 5 and 7 minutes.
- Upload the video (Google Drive / YouTube unlisted) and set **view** permission; put the link in the report (User Support section) and send it to me.
