"""Build the project report from projectReportTemplate-2027.docx.

Usage:
    python scripts/build_report.py [--summary docs/benchmark/summary.json] [--out docs/Report.docx]
"""
import argparse
import json
from pathlib import Path

import docx
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt
from docx.text.paragraph import Paragraph

ROOT = Path(__file__).resolve().parent.parent
COURSE = ROOT.parent
TEMPLATE = COURSE / "projectReportTemplate-2027.docx"
FIG = ROOT / "docs" / "figures"
SHOTS = ROOT / "docs" / "screenshots"

APP_URL = "http://165.227.143.95:8501"
GITHUB_URL = "https://github.com/nolimitkkh/cloud-spark-analytics"
VIDEO_URL = "[Video demonstration link — to be added]"


def set_text(p, text, bold_prefix=None):
    for child in list(p._p):
        if child.tag in (qn("w:r"), qn("w:hyperlink"), qn("w:ins"), qn("w:del")):
            p._p.remove(child)
    if text:
        r = p.add_run(text)
        if bold_prefix and text.startswith(bold_prefix):
            r.bold = True
    return p


def new_after(p, parent):
    el = OxmlElement("w:p")
    p._p.addnext(el)
    return Paragraph(el, parent)


def write_blocks(p, text, parent):
    """Replace p with the first block of `text`; insert following blocks (split on blank lines)."""
    blocks = [b.strip() for b in text.strip().split("\n\n") if b.strip()]
    set_text(p, blocks[0])
    cur = p
    for b in blocks[1:]:
        np = new_after(cur, parent)
        if b.startswith("## "):
            r = np.add_run(b[3:])
            r.bold = True
        else:
            np.add_run(b)
        cur = np
    return cur


def add_picture(p, parent, path, width_in=6.3, caption=None):
    np = new_after(p, parent)
    np.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = np.add_run()
    run.add_picture(str(path), width=Inches(width_in))
    if caption:
        cp = new_after(np, parent)
        cp.alignment = WD_ALIGN_PARAGRAPH.CENTER
        r = cp.add_run(caption)
        r.italic = True
        r.font.size = Pt(9)
        return cp
    return np


def add_table(p, parent, data, header=True):
    doc = parent if hasattr(parent, "add_table") else parent.part.document
    tbl = doc.add_table(rows=len(data), cols=len(data[0]))
    try:
        tbl.style = "Table Grid"
    except Exception:
        pass
    for i, row in enumerate(data):
        for j, val in enumerate(row):
            cell = tbl.cell(i, j)
            cell.text = ""
            r = cell.paragraphs[0].add_run("" if val is None else str(val))
            r.font.size = Pt(9)
            if i == 0 and header:
                r.bold = True
    p._p.addnext(tbl._tbl)
    spacer = new_after(Paragraph(tbl._tbl, p._parent), parent)
    return spacer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--summary", default=str(ROOT / "docs" / "benchmark" / "summary.json"))
    ap.add_argument("--out", default=str(ROOT / "docs" / "SICT4313_Project_Report.docx"))
    args = ap.parse_args()

    summary = json.loads(Path(args.summary).read_text()) if Path(args.summary).exists() else {}
    doc = docx.Document(str(TEMPLATE))
    P = doc.paragraphs  # body paragraphs of the template (order is fixed)

    # ---------------- benchmark numbers ----------------
    kmeans_rows = summary.get("kmeans", [])
    cls_rows = summary.get("classification", [])
    by_task = {"kmeans": kmeans_rows, "classification": cls_rows}

    def fmt_row(r):
        return [f"{r['workers']} Machine{'s' if r['workers'] > 1 else ''}", f"{r['mean_sec']:.2f}",
                f"{r['speedup_mean']:.2f}", f"{r['efficiency_mean']:.2f}"]

    # fill template benchmark table (mean values)
    if kmeans_rows and len(doc.tables) > 1:
        tbl = doc.tables[1]
        for i, r in enumerate(kmeans_rows):
            if i + 1 < len(tbl.rows):
                vals = fmt_row(r)
                for c in range(4):
                    tbl.cell(i + 1, c).text = vals[c]

    def speed_summary_text(task):
        rows = by_task.get(task) or []
        if not rows:
            return f"{task}: results unavailable."
        t1 = rows[0]["mean_sec"]
        parts = [f"{r['workers']} worker(s): {r['mean_sec']:.1f} s (median {r['median_sec']:.1f} s), speedup {r['speedup_mean']:.2f}×, efficiency {r['efficiency_mean']:.2f}" for r in rows]
        return f"{task} (T1 = {t1:.1f} s): " + "; ".join(parts) + "."

    # ---------------- Abstract ----------------
    write_blocks(P[2],
        "This report presents the design, implementation and cloud deployment of a Cloud-Based Parallel Data Processing "
        "Service built for the Cloud and Distributed Systems (SICT 4313) course. The service allows a user to upload a dataset "
        "(CSV, JSON or Parquet), inspect and prepare it, and launch Apache Spark analytics and machine-learning tasks. "
        "The application is deployed on DigitalOcean: a Streamlit web interface and the backend service run on a master Droplet, "
        "all datasets and outputs are stored in DigitalOcean Spaces (S3-compatible object storage), and the processing is "
        "executed by an Apache Spark 3.5.10 Standalone cluster (1 master + 8 worker Droplets, each 2 vCPU / 4 GB) through spark-submit.\n\n"
        "The system was evaluated on the NYC TLC Yellow Taxi 2025 dataset (24,083,384 rows × 20 columns, 389.3 MB of Parquet "
        "stored in cloud storage). A Spark preparation job computed a full data profile (rows, columns, data types, missing "
        "values, distinct counts, min/max/mean/median/stddev) and applied cleaning operations that removed 1,867,860 invalid "
        "or duplicate rows. Four Spark MLlib/SQL tasks were implemented: Random Forest classification of tipped trips "
        "(accuracy 0.955, F1 0.954, AUC-ROC 0.945), K-Means clustering (k = 4, silhouette 0.658), FP-Growth association-rule "
        "mining (3,349 rules) and time-based aggregation (peak at 18:00 with 1,533,583 trips). A scalability study measured a "
        "K-Means and a classification workload on 1, 2, 4 and 8 worker nodes (three runs per configuration) and computed "
        "speedup and efficiency using the 1-worker execution as the baseline: "
        + speed_summary_text("kmeans") + " " + speed_summary_text("classification"),
        doc)

    # ---------------- Introduction ----------------
    write_blocks(P[4],
        "Cloud computing platforms provide elastic compute and storage that can be rented on demand. This project applies "
        "these ideas by building a cloud-based parallel data processing service in which the user works only through a web "
        "interface while all heavy processing is performed by Apache Spark on a cloud cluster and all data lives in cloud "
        "object storage. The service follows the cloud-based development approach studied in the course: cloud storage is "
        "separated from compute, the compute cluster is an elastically provisioned Spark Standalone cluster on virtual "
        "machines (Droplets), and the application itself is a small three-tier system (Streamlit UI, Python backend with a "
        "metadata database, and Spark jobs) deployed as a systemd service on the cloud.", doc)
    write_blocks(P[5],
        "The report covers the full lifecycle of the service: requirements and levels of abstraction, architecture and "
        "detailed design, implementation on DigitalOcean (Droplets, Spaces, cloud-init provisioning and deployment), the "
        "Spark data preparation and analytics/ML operations, and the experiments and scalability evaluation (speedup and "
        "efficiency for 1, 2, 4 and 8 workers). Screenshots of the application pages and of Spark jobs running on the cloud "
        "platform are included, together with the links to the running application, the source code repository and the "
        "demonstration video.", doc)

    # ---------------- Requirements ----------------
    write_blocks(P[7],
        "The service implements the requirements of the project specification as the following user stories:\n\n"
        "## 2.1 Dataset upload and validation\n"
        "As a user, I can upload a dataset in CSV, JSON or Parquet format through the web interface, and the service stores it "
        "in cloud storage and displays basic information about it (row count, column count, data types, missing values, "
        "distinct counts, size and a preview of the first rows) after a Spark inspection job completes.\n\n"
        "## 2.2 Cloud storage and job execution\n"
        "As a user, my uploaded dataset is stored in DigitalOcean Spaces (s3a://spark-cloud-52b7d544/raw/<dataset_id>/), and every "
        "operation is executed by a Spark job that reads the dataset from that cloud storage, runs the selected operations, and "
        "writes all result outputs back to cloud storage (results/<job_id>/).\n\n"
        "## 2.3 Job monitoring and history\n"
        "As a user, I can see the current status of every submitted job (queued, running, completed or failed) together with its "
        "submission/start/finish timestamps, parameters, duration and the error message (tail of the Spark driver log) if it "
        "failed, and I can review the full history of previous runs on the Jobs & History page.\n\n"
        "## 2.4 Data preparation for Spark parallel processing\n"
        "As a user, Spark computes, displays and saves the data profile with more than five measures (rows, columns, data types, "
        "missing count and percentage per column, distinct-value counts, min, max, mean, median, stddev and dataset size) and "
        "applies at least two cleaning operations (normalize column names, range filters, fill missing values, drop rows with "
        "missing values, drop duplicate rows, derive new features). The prepared dataset is saved as Parquet and a prepared-data "
        "summary is shown and can be downloaded.\n\n"
        "## 2.5 Spark parallel analytics and machine learning\n"
        "As a user, I can launch four Spark tasks on the prepared data: a supervised Random Forest classification (predicting "
        "whether a trip is tipped; Linear Regression is used automatically for continuous targets), a K-Means clustering task, "
        "an FP-Growth association-rule mining task, and a time-based aggregation task. For every task the selected operation and "
        "its key results are shown in the application and the outputs (summary JSON, tables, models) are saved to cloud storage.\n\n"
        "## 4 User interface\n"
        "As a user, I can upload a dataset, select preparation and analytics operations, submit a job, monitor its status, view "
        "results and download output artifacts from a single web application.", doc)
    write_blocks(P[8],
        "The service works at three levels of abstraction. At the user level, the Streamlit interface presents five pages "
        "(Upload & Inspect, Prepare, Analytics, Jobs & History, Results) and needs no knowledge of Spark or cloud storage. At the "
        "service level, the backend (app/backend.py) stores dataset metadata and job records in SQLite, uploads files to cloud "
        "storage, submits Spark jobs with spark-submit to the Standalone master, monitors each job process and reads its "
        "summary.json from cloud storage. At the processing level, six PySpark programs read the dataset from Spaces with the "
        "s3a:// connector, distribute the work over the worker Droplets and write the results back to Spaces. The cloud provider "
        "level supplies Droplets (compute), Spaces (object storage), private VPC networking and the firewall used by the cluster.", doc)

    # ---------------- Architecture and Design ----------------
    last = write_blocks(P[10],
        "The big picture of the system is shown in Figure 1. A user browser talks to the Streamlit application running on the "
        "master Droplet (port 8501). The backend talks to DigitalOcean Spaces through the S3 API (boto3) and to the Spark "
        "Standalone master (spark://10.114.0.2:7077) by submitting PySpark jobs. Each Spark driver runs on the master Droplet "
        "and distributes tasks over the eight worker Droplets; both the input datasets and the output artifacts are read from / "
        "written to Spaces using the Hadoop S3A connector (hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262). The metadata "
        "database (SQLite) stores the dataset registry and the job history next to the backend.", doc)
    last = add_picture(last, doc, FIG / "architecture.png", 6.4, "Figure 1. System architecture on DigitalOcean (Droplets + Spaces + Spark Standalone).")

    last = write_blocks(P[11],
        "The functional components established on the cloud platform are: (1) the Streamlit UI; (2) the backend service with "
        "the dataset registry and the job manager (submit, monitor, history); (3) the SQLite metadata database; (4) DigitalOcean "
        "Spaces object storage with the prefixes raw/, results/<job_id>/ and results/<job_id>/prepared/; (5) the Spark "
        "Standalone cluster (Spark Master on the master Droplet and Spark workers on the worker Droplets); and (6) six PySpark "
        "jobs. The ML tasks use Spark MLlib pipelines: the supervised task builds a VectorAssembler + RandomForestClassifier "
        "pipeline (50 trees, depth 6) trained on a bounded sample (max 300,000 rows) with an 80/20 train/test split and is "
        "evaluated with accuracy, weighted F1/precision/recall, AUC-ROC, AUC-PR and a confusion matrix; the unsupervised task "
        "builds VectorAssembler + StandardScaler + KMeans (k = 4, maxIter = 12) and reports inertia, silhouette (on a bounded "
        "sample) and cluster profiles in original units; the FP-Growth task converts each trip into a basket of discretized "
        "attributes (distance bucket, time-of-day, weekday/weekend, passenger bucket, payment type, tipped flag, fare bucket) "
        "and mines rules with minimum support 0.02 and minimum confidence 0.4; the time aggregation groups trips by hour of "
        "day, by date, and builds a day-of-week × hour heatmap.", doc)

    last = write_blocks(P[12],
        "The main modules are: app/backend.py (SQLite metadata store, upload, job submission and monitoring), app/cloud.py "
        "(cloud adapters: DigitalOcean Spaces S3 storage and Spark submit runner), app/streamlit_app.py (the web UI), and "
        "spark_jobs/common.py plus six job scripts (inspect_dataset.py, prepare.py, task_classification.py, task_kmeans.py, "
        "task_fpgrowth.py, task_timeagg.py). The metadata data model has two tables. datasets(id, name, filename, format, "
        "size_bytes, path, prepared_path, uploaded_at, status, info_json) stores each uploaded dataset and the location of its "
        "prepared Parquet data. jobs(id, dataset_id, task, params_json, status, submitted_at, started_at, finished_at, error, "
        "output_dir, summary_json, run_ref) stores each submitted job with its lifecycle state and result summary. The same "
        "summary.json that is stored in cloud storage is copied into the jobs table when the job completes so that the UI can "
        "render results immediately.", doc)

    last = write_blocks(P[13],
        "The user interface is a Streamlit application with a sidebar (navigation, active-dataset selector, prepared-data "
        "indicator and auto-refresh switch) and five pages. Upload & Inspect uploads a CSV/JSON/Parquet file, stores it in "
        "Spaces and displays the inspection job state, the schema & column profile table and a preview. Prepare presents the "
        "cleaning operations (normalize column names, drop duplicates, fill missing values, drop rows with missing values, add "
        "derived features and up to three numeric range filters), submits the preparation job and renders the profile before "
        "cleaning, the applied-operations log (rows before/after/removed), the remaining missing values and a preview of the "
        "prepared data. Analytics contains one form per task (target column and tree parameters for the supervised task, k and "
        "maxIter for K-Means, minSupport/minConfidence for FP-Growth, timestamp column for time aggregation) and displays the "
        "latest result of each task. Jobs & History lists all jobs with status, timestamps, duration and error summary and "
        "shows the selected job's parameters and full error message. Results lets the user pick any completed job, view its "
        "metrics/tables/charts and download output artifacts stored in cloud storage.", doc)

    last = write_blocks(P[14],
        "Real-world constraints of the DigitalOcean environment influenced the design. The account's droplet limit is 10, so the "
        "cluster uses at most 1 master + 8 workers (9 Droplets) and the remaining worker Droplets are kept stopped or destroyed "
        "after the evaluation. Each Droplet has 4 GB RAM, so Spark workers are configured with 3 GB worker memory and 2.5 GB "
        "executor memory, 2 cores per worker, and the supervised task uses a bounded sample of 300,000 rows to keep the "
        "training time and memory reasonable. Droplets are billed hourly; Spaces is billed monthly (the bucket is required for "
        "cloud storage). The cluster nodes communicate over the private VPC network (10.114.0.0/20); the firewall (ufw) only "
        "exposes SSH (22), the Streamlit port (8501) and the Spark master UI (8080), and allows all traffic from the VPC range "
        "10.0.0.0/8. Spark's driver host is pinned to the master private IP because the public hostname would not resolve between "
        "the Droplets.", doc)

    # ---------------- Implementation ----------------
    last = write_blocks(P[16],
        "Implementation is organized in three layers. The Python backend (app/backend.py) exposes upload_dataset(), submit_job(), "
        "refresh_active_jobs(), list_artifacts() and read_artifact() over a SQLite database. Uploading a dataset writes the bytes "
        "to Spaces using boto3 put_object (raw/<dataset_id>/<filename>) and immediately submits an inspect job. Every Spark job "
        "shares the same CLI contract (--input, --format, --output, --params) and writes a summary.json file through the Hadoop "
        "File System API, which makes the jobs portable across local disk, gs:// and s3a:// paths. With RUNNER_BACKEND=spark the "
        "backend launches /opt/spark/bin/spark-submit --master spark://10.114.0.2:7077 /opt/sparkapp/spark_jobs/<job>.py ... , "
        "stores the process id and starts a monitor thread that waits for the process, reads summary.json from Spaces and "
        "updates the job row (running → completed/failed) with the tail of the driver log as the error message. With "
        "STORAGE_BACKEND=s3 the artifact helpers list and read objects from Spaces. The PySpark jobs use only the DataFrame/SQL "
        "API and MLlib: common.py provides the Spark session, the input reader (Parquet/CSV/JSON), the approximate "
        "null/distinct profile, numeric statistics including approximate medians, preview conversion and JSON/CSV writers; "
        "prepare.py computes the profile before cleaning, applies the selected operations sequentially, saves the prepared "
        "Parquet and the after-summary; task_classification.py fits a Random Forest (or Linear Regression when the target is "
        "continuous) on a cached bounded sample; task_kmeans.py runs a StandardScaler + KMeans pipeline and reports cluster "
        "profiles; task_fpgrowth.py builds trip baskets and mines association rules; task_timeagg.py aggregates by hour, date "
        "and weekday × hour.", doc)

    last = write_blocks(P[17],
        "The data model in the cloud platform consists of the SQLite tables datasets and jobs described in the design section "
        "and the object layout in DigitalOcean Spaces: raw/<dataset_id>/ contains the original uploaded files (six monthly "
        "Parquet files for the demo dataset), results/<job_id>/summary.json contains the job result summary, "
        "results/<job_id>/prepared/ contains the prepared Parquet dataset written by the preparation job, results/<job_id>/model/ "
        "contains saved MLlib models (when saving succeeds) and results/<job_id>/hourly_summary.csv and daily_summary.csv "
        "contain the time-aggregation outputs. The backend reads and writes these objects through boto3; the Spark jobs read "
        "and write them through the s3a:// file system.", doc)

    last = write_blocks(P[18],
        "The mapping between the program and DigitalOcean is as follows: each program tier runs on a Droplet (the Streamlit UI, "
        "backend and Spark Master on the master Droplet 165.227.143.95 / 10.114.0.2; the eight Spark workers on Droplets "
        "spark-worker-1..8 with private IPs 10.114.0.3–10.114.0.10); cloud storage is the Spaces bucket "
        "spark-cloud-52b7d544 in region fra1 (endpoint https://fra1.digitaloceanspaces.com); the firewall is ufw on each "
        "Droplet. Deployment is automated by scripts: do_setup.py registers the SSH key and creates the Spaces key and bucket; "
        "do_deploy.py creates Droplets with a cloud-init script (deploy/spark_bootstrap.sh) that installs OpenJDK 17, Python 3, "
        "Spark 3.5.10 and the S3A jars, writes spark-env.sh (SPARK_LOCAL_IP, SPARK_MASTER_HOST, 2 worker cores, 3 GB worker "
        "memory) and spark-defaults.conf (S3A endpoint/credentials, executor memory 2.5 GB, 2 cores, 2 GB driver, 32 shuffle "
        "partitions), starts the Spark master and workers, and enables ufw; deploy-app tars the application code to /opt/sparkapp, "
        "creates a virtualenv with streamlit, pandas and boto3, writes the .env configuration and installs the sparkapp systemd "
        "service; upload_to_spaces.py uploads the six Parquet files; seed_dataset.py registers the dataset and runs the inspect "
        "and preparation jobs; run_tasks.py runs the four analytics tasks; do_benchmark.py performs the scalability study. Two "
        "implementation issues were found and fixed during testing: the Spark driver host had to be set to the master private "
        "address for executors to connect, and the supervised job had to cache the sampled training DataFrame to avoid a "
        "driver heap exhaustion while planning the Random Forest.", doc)

    # ---------------- Experiments and Evaluation ----------------
    last = write_blocks(P[20],
        "Dataset. The evaluation uses the NYC TLC Yellow Taxi Trip Records for January–June 2025 obtained from the public NYC "
        "TLC website (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The six monthly Parquet files occupy "
        "408,199,712 bytes (389.3 MB) and contain 24,083,384 rows and 20 columns (pickup/dropoff timestamps, trip distance, "
        "passenger count, rate code, store-and-forward flag, pickup/dropoff location IDs, payment type, fare, extra, tax, tip, "
        "tolls, surcharges, total amount). The data is stored in DigitalOcean Spaces and read by Spark with s3a://.\n\n"
        "Data preparation. The preparation job (Spark) computed the profile of all 20 columns (rows, columns, data types, "
        "non-null/missing counts and percentages, distinct counts, min/max/mean/median/stddev for numeric columns, size) and "
        "applied six operations: column-name normalization, range filters (fare_amount 0–500, trip_distance 0.01–200, "
        "tip_amount 0–200), missing-value filling (numeric medians / “Unknown” for text), duplicate removal and feature "
        "derivation (hour, day_of_week, is_weekend, event_date, duration_min, speed_mph, tipped, tip_pct). It removed 1,867,860 "
        "rows and produced 22,215,524 clean rows saved as Parquet in Spaces. Main profile facts: passenger_count, RatecodeID, "
        "store_and_fwd_flag, congestion_surcharge and Airport_fee each have 15.5% missing in the raw data; fare_amount ranges "
        "from −899 to 863,954.79 and trip_distance up to 312,722.6 before filtering, which justifies the range filters.\n\n"
        "Performance methodology. Two tasks were selected for the scalability evaluation: K-Means (k = 4, maxIter = 12, "
        "rows capped to a 4,000,000-row sample drawn by Spark from the full 22.2M-row prepared dataset) and the Random Forest classification (numTrees = 50, maxDepth = 6, max_rows = 300,000). Both were "
        "run on the same prepared dataset and with identical parameters for cluster sizes of 1, 2, 4 and 8 worker Droplets; the "
        "worker daemons were switched on/off on the same eight Droplets, the Spark master reported exactly n alive workers "
        "before each configuration, and each configuration was executed three times. The measured time is the wall-clock "
        "duration of the Spark job from spark-submit to normal process termination (excluding cluster bootstrapping, data "
        "upload and JVM start-up is included); the table below reports the mean time and the speedup/efficiency computed from "
        "the 1-worker baseline, while the full table with median, min and max is reported afterwards.", doc)

    # fill template table values were set above; augment formula paragraph
    last = write_blocks(P[23],
        "Performance results and discussion. The extended measurements (mean, median, minimum and maximum of the three runs) "
        "are summarised in Table 2.\n\n" + speed_summary_text("kmeans") + "\n\n" + speed_summary_text("classification") + "\n\n"
        "The results show the expected behaviour of a distributed Spark workload. Execution time decreases as the number of "
        "worker nodes grows, but the speedup is sub-linear and the efficiency decreases with cluster size. For K-Means the "
        "speedup reaches about " + (f"{by_task['kmeans'][-1]['speedup_mean']:.2f}× on 8 workers with efficiency {by_task['kmeans'][-1]['efficiency_mean']:.2f}" if by_task.get("kmeans") else "-") + ", and for classification about "
        + (f"{by_task['classification'][-1]['speedup_mean']:.2f}× on 8 workers with efficiency {by_task['classification'][-1]['efficiency_mean']:.2f}" if by_task.get("classification") else "-") + ". The difference between ideal linear scaling and the measurements comes from several sources of overhead: fixed job start-up and Spark context creation, reading the dataset from object storage, the shuffle and serialization of data between stages, the driver-side coordination, and the sequential parts of each job (Amdahl's law). In K-Means every iteration requires a full pass over the data and a reduce of the cluster statistics, so the per-iteration synchronisation cost does not shrink with more workers; the single-worker configuration also has the largest memory pressure (one executor on 3 GB), which can cause spills that make the baseline slower and partially inflate the apparent 2-worker gain. The classification task is dominated by reading the dataset, sampling the 300,000 training rows and training 50 trees on 2-core executors; beyond 4 workers, the added workers mainly reduce the tree-training time while the sampling and data-reading stages scale less, which lowers the efficiency at 8 workers. Overall the cluster scales effectively in the range 1–4 workers and shows diminishing returns at 8 workers, which is consistent with the bounded dataset size (389 MB of Parquet) and the per-job overheads listed above. Larger datasets, more iterations and avoiding the small training sample would shift the curves towards better efficiency at larger cluster sizes.", doc)

    if by_task.get("kmeans") or by_task.get("classification"):
        data = [["Task", "Workers", "Runs", "Mean (s)", "Median (s)", "Min (s)", "Max (s)", "Speedup (mean)", "Efficiency (mean)", "Speedup (median)", "Efficiency (median)"]]
        for task in ("kmeans", "classification"):
            for r in by_task.get(task) or []:
                data.append([task, r["workers"], r["runs"], r["mean_sec"], r["median_sec"], r["min_sec"], r["max_sec"],
                             r["speedup_mean"], r["efficiency_mean"], r["speedup_median"], r["efficiency_median"]])
        last = add_table(last, doc, data)
        last = write_blocks(last, "Table 2. Extended performance measurements (three runs per configuration; mean and median values are reported).", doc)
        last = add_picture(last, doc, FIG / "benchmark_time_speedup.png", 6.3,
                           "Figure 2. Execution time (bars/line vs left axis) and speedup vs ideal linear speedup (right axis) for K-Means and classification.")
        last = add_picture(last, doc, FIG / "benchmark_efficiency.png", 5.6,
                           "Figure 3. Parallel efficiency (speedup / n) versus number of workers.")

    last = write_blocks(last,
        "Analytics and machine-learning results. Supervised classification (tipped target, 315,741 rows used after sampling, "
        "253,003 train / 62,738 test rows): accuracy 0.9547, weighted F1 0.9544, weighted precision 0.9546, weighted recall "
        "0.9547, AUC-ROC 0.9451, AUC-PR 0.9589; the confusion matrix on the test set is [[18,639, 1,898], [946, 41,255]] and the "
        "most important features are payment_type (0.774), extra (0.095), hour (0.026), ratecodeid (0.022) and "
        "improvement_surcharge (0.017). K-Means (k = 4 on 22,215,524 rows): silhouette 0.658, inertia 62,905,634.2; the four "
        "clusters are: cluster 0 (82.9% of rows, short trips: avg distance 1.85, fare 13.39, tip 2.17, duration 12.1 min), "
        "cluster 1 (10.2%, longer trips: distance 8.29, fare 39.99, tip 5.09, 32.1 min), cluster 2 (0.03%, extreme outliers: "
        "duration 1,400 min, tolls 0.79) and cluster 3 (6.9%, long toll trips: distance 14.24, fare 59.93, tip 10.70, tolls "
        "7.14). FP-Growth (1,049,511 sampled trips, 3,349 rules at support ≥ 0.02 and confidence ≥ 0.4) produced rules such as "
        "{pay=cash, day=weekend, pax=1} ⇒ {tip=no} (confidence 1.00, lift 3.04) and {pax=2, time=evening, dist=short, "
        "tip=yes} ⇒ {pay=card} (confidence 1.00, lift 1.44). Time-based aggregation shows a clear evening peak at 18:00 with "
        "1,533,583 trips, 184 daily buckets and the busiest day 2025-05-17.\n\n"
        "Spark jobs running on the cloud platform (Spark Master UI, 1 worker alive during the benchmark and earlier completed "
        "applications) are shown in Figure 4; the main application screens are shown in Figures 5–9."
        , doc)
    shots = [
        ("01_spark_master_running.png", "Figure 4. Spark Master UI (spark://10.114.0.2:7077) on the master Droplet with a running K-Means job on the cloud cluster."),
        ("02_app_upload_inspect.png", "Figure 5. Upload & Inspect page after the inspection Spark job completed on the 24.1M-row cloud dataset."),
        ("03_app_prepare.png", "Figure 6. Data Preparation page: selected operations, preparation job summary and the Spark-computed data profile."),
        ("04_app_analytics.png", "Figure 7. Analytics page: the supervised Random Forest task results (metrics, feature list, confusion matrix)."),
        ("05_app_jobs_history.png", "Figure 8. Jobs & History page: job states, timestamps, durations and error information."),
        ("06_app_results.png", "Figure 9. Results page: metrics, confusion matrix and downloadable artifacts for a completed job."),
    ]
    for fname, cap in shots:
        pth = SHOTS / fname
        if pth.exists():
            last = add_picture(last, doc, pth, 6.2, cap)

    # ---------------- User Support ----------------
    last = write_blocks(P[25],
        "The application is accessed through a standard web browser. Workflow: (1) open the application link; (2) on the "
        "Upload & Inspect page upload a CSV, JSON or Parquet dataset (up to 300 MB) and wait for the automatic inspection job "
        "to complete to see its schema, missing-value profile and preview; (3) on the Prepare page select the cleaning "
        "operations and range filters and press “Run preparation job”, then review the profile, the operations log and the "
        "prepared-data summary; (4) on the Analytics page run the four tasks: supervised learning (target, numTrees, maxDepth, "
        "max rows), K-Means (k, maxIter), FP-Growth (minSupport, minConfidence) and time-based aggregation (timestamp column); "
        "(5) follow every job on the Jobs & History page (queued, running, completed, failed with the error message); (6) on the "
        "Results page select a completed job to see its tables, metrics and charts and to download the output artifacts stored "
        "in cloud storage. The page refreshes automatically while jobs are active. No login is required. The demo dataset (NYC "
        "TLC Yellow Taxi 2025 H1) is already registered and fully prepared in the running application.", doc)
    write_blocks(P[26],
        "Running application link: " + APP_URL + " — open in any browser; no username or password is needed, the demo dataset "
        "“NYC TLC Yellow Taxi 2025 H1” is preselected. (The Spark cluster currently keeps 1 master + 2 worker Droplets online.)", doc)
    write_blocks(P[27], "GitHub repository of the project (source code, Spark jobs, provisioning scripts and README): " + GITHUB_URL, doc)
    write_blocks(P[28], "Video demonstration (5–7 minutes): " + VIDEO_URL, doc)

    # ---------------- Conclusion ----------------
    write_blocks(P[30],
        "The project delivered a complete cloud-based parallel data processing service on DigitalOcean. Users upload datasets "
        "through a Streamlit interface; the files are stored in DigitalOcean Spaces; six PySpark jobs run on a Spark 3.5.10 "
        "Standalone cluster of Droplets, read and write the data through the S3A connector, and the results and job states are "
        "displayed in the application with full history and downloadable artifacts. The four required analytics/ML tasks "
        "(Random Forest classification, K-Means, FP-Growth and time-based aggregation) produced meaningful results on the "
        "24.1M-row NYC TLC dataset, and the scalability study with 1, 2, 4 and 8 worker nodes quantified speedup and efficiency "
        "and explained the observed sub-linear scaling through start-up, shuffle, synchronization and sequential overheads.\n\n"
        "Issues that were resolved during the work: Spark workers must advertise the VPC private IP and the driver host must be "
        "set to the master private address; the S3A connector requires the hadoop-aws and aws-java-sdk-bundle jars on every "
        "node; the supervised job needed a cached sample to avoid driver memory exhaustion on the large dataset. Remaining "
        "issues and recommendations: the service has no user authentication and uses a single metadata database on the master "
        "Droplet; the cluster size is fixed at provisioning time (the two extra benchmark workers can be started or stopped "
        "manually and the droplet limit of 10 caps the cluster at 9 nodes); storage is a single Spaces region; future work "
        "could add automatic cluster scaling, a managed database for job metadata, checkpointing/streaming tasks, a larger "
        "benchmark dataset and pricing/cost dashboards.", doc)

    # ---------------- References ----------------
    write_blocks(P[32], "The following sources were used:", doc)
    refs = [
        "[1] K. Hwang, G. C. Fox and J. J. Dongarra, Distributed and Cloud Computing: From Parallel Processing to the Internet of Things, Morgan Kaufmann, 2011.",
        "[2] J. Dean and S. Ghemawat, “MapReduce: Simplified Data Processing on Large Clusters”, OSDI 2004 / Communications of the ACM, 2008.",
        "[3] M. Zaharia, M. Chowdhury, T. Das, A. Dave, J. Ma, M. McCauley, M. J. Franklin, S. Shenker and I. Stoica, “Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing”, NSDI 2012.",
        "[4] Apache Spark 3.5 documentation — Spark Standalone Mode, Spark SQL/DataFrame API, Spark MLlib (FP-Growth, K-Means, Random Forest) and Hadoop S3A file system, https://spark.apache.org/docs/3.5.10/.",
        "[5] DigitalOcean documentation — Droplets, Spaces (S3-compatible object storage) and cloud-init, https://docs.digitalocean.com/.",
        "[6] NYC Taxi & Limousine Commission, TLC Trip Record Data (Yellow Taxi 2025), https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page.",
        "[7] F. Chang et al., “Bigtable: A Distributed Storage System for Structured Data”, OSDI 2006 (cloud data platforms background).",
        "[8] M. Armbrust et al., “A View of Cloud Computing”, Communications of the ACM, 2010.",
    ]
    set_text(P[33], refs[0])
    set_text(P[34], refs[1])
    cur = P[34]
    for r in refs[2:]:
        np = new_after(cur, doc)
        np.add_run(r)
        cur = np
    set_text(P[35], "")

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    doc.save(str(out))
    print("report saved:", out)


if __name__ == "__main__":
    main()
