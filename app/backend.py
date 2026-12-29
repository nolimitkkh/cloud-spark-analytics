"""Backend for the Cloud-Based Parallel Data Processing Service.

Contains:
  - SQLite metadata store (datasets, jobs)
  - Local storage helpers
  - Local Spark runner (spark-submit style subprocesses) for development
The cloud runner/storage adapters are added in `cloud.py` when deploying.
"""
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("APP_DATA_DIR", ROOT / "data"))
STORE_DIR = Path(os.environ.get("STORE_DIR", DATA_DIR / "store"))
RUNS_DIR = Path(os.environ.get("RUNS_DIR", DATA_DIR / "runs"))
DB_PATH = Path(os.environ.get("APP_DB", DATA_DIR / "app.db"))
JOBS_DIR = ROOT / "spark_jobs"

# JDK 17 is required by Spark; fall back to JAVA_HOME if the bundled path is absent.
_DEFAULT_JDK = Path(r"C:\Users\newkk\jdk17")
if not os.environ.get("JAVA_HOME") and _DEFAULT_JDK.exists():
    os.environ["JAVA_HOME"] = str(_DEFAULT_JDK)

# Windows needs winutils.exe + hadoop.dll for Spark local file-system access.
_DEFAULT_HADOOP = Path(r"C:\Users\newkk\hadoop")
if _DEFAULT_HADOOP.exists():
    os.environ.setdefault("HADOOP_HOME", str(_DEFAULT_HADOOP))
    os.environ["PATH"] = str(_DEFAULT_HADOOP / "bin") + os.pathsep + os.environ.get("PATH", "")

# Local Spark jobs run inside WSL (Linux) on Windows machines because the native
# Hadoop DLL is blocked by this laptop's Application Control policy.
WSL_DISTRO = os.environ.get("WSL_DISTRO", "Ubuntu")
WSL_PYTHON = os.environ.get("WSL_PYTHON", "/home/l0ffytaro/sparkenv/bin/python")
LOCAL_RUNNER = os.environ.get("LOCAL_RUNNER") or ("wsl" if (os.name == "nt" and shutil.which("wsl")) else "windows")
LOCAL_SPARK_MASTER = os.environ.get("LOCAL_SPARK_MASTER", "local[4]")

# Cloud mode: STORAGE_BACKEND=gcs + RUNNER_BACKEND=dataproc (see app/cloud.py)
STORAGE_BACKEND = os.environ.get("STORAGE_BACKEND", "local")
RUNNER_BACKEND = os.environ.get("RUNNER_BACKEND", "local")


def _wsl_path(p) -> str:
    """Convert a Windows path (C:\\...) to its WSL mount path (/mnt/c/...)."""
    p = str(p)
    if p.startswith("/"):
        return p
    drive, rest = os.path.splitdrive(os.path.abspath(p))
    return "/mnt/" + drive[:1].lower() + rest.replace("\\", "/")

TASKS = {
    "inspect": {"script": "inspect_dataset.py", "label": "Inspect dataset"},
    "prepare": {"script": "prepare.py", "label": "Data preparation"},
    "classification": {"script": "task_classification.py", "label": "Supervised learning (classification)"},
    "kmeans": {"script": "task_kmeans.py", "label": "Unsupervised learning (K-Means)"},
    "fpgrowth": {"script": "task_fpgrowth.py", "label": "Association rules (FP-Growth)"},
    "timeagg": {"script": "task_timeagg.py", "label": "Time-based aggregation"},
}
ANALYTICS_TASKS = ["classification", "kmeans", "fpgrowth", "timeagg"]
PREPARED_TASKS = set(ANALYTICS_TASKS)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_id():
    return uuid.uuid4().hex[:10]


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------
def _connect():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    return con


def init_db():
    con = _connect()
    with con:
        con.execute(
            """CREATE TABLE IF NOT EXISTS datasets (
                id TEXT PRIMARY KEY, name TEXT, filename TEXT, format TEXT,
                size_bytes INTEGER, path TEXT, prepared_path TEXT,
                uploaded_at TEXT, status TEXT, info_json TEXT
            )"""
        )
        con.execute(
            """CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, dataset_id TEXT, task TEXT, params_json TEXT,
                status TEXT, submitted_at TEXT, started_at TEXT, finished_at TEXT,
                error TEXT, output_dir TEXT, summary_json TEXT, run_ref TEXT
            )"""
        )
    con.close()


def add_dataset(name, filename, fmt, size_bytes, path, ds_id=None, prepared_path=None):
    ds_id = ds_id or new_id()
    con = _connect()
    with con:
        con.execute(
            "INSERT INTO datasets (id,name,filename,format,size_bytes,path,prepared_path,uploaded_at,status,info_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (ds_id, name, filename, fmt, int(size_bytes), str(path), prepared_path, now_iso(), "uploaded", None),
        )
    con.close()
    return ds_id


def update_dataset(ds_id, **fields):
    if not fields:
        return
    keys = list(fields.keys())
    con = _connect()
    with con:
        con.execute(
            f"UPDATE datasets SET {', '.join(k + '=?' for k in keys)} WHERE id=?",
            [fields[k] for k in keys] + [ds_id],
        )
    con.close()


def get_dataset(ds_id):
    con = _connect()
    row = con.execute("SELECT * FROM datasets WHERE id=?", (ds_id,)).fetchone()
    con.close()
    return dict(row) if row else None


def list_datasets():
    con = _connect()
    rows = con.execute("SELECT * FROM datasets ORDER BY uploaded_at DESC").fetchall()
    con.close()
    return [dict(r) for r in rows]


def add_job(dataset_id, task, params, output_dir):
    job_id = new_id()
    con = _connect()
    with con:
        con.execute(
            "INSERT INTO jobs (id,dataset_id,task,params_json,status,submitted_at,output_dir) VALUES (?,?,?,?,?,?,?)",
            (job_id, dataset_id, task, json.dumps(params or {}), "queued", now_iso(), str(output_dir)),
        )
    con.close()
    return job_id


def update_job(job_id, **fields):
    if not fields:
        return
    keys = list(fields.keys())
    con = _connect()
    with con:
        con.execute(
            f"UPDATE jobs SET {', '.join(k + '=?' for k in keys)} WHERE id=?",
            [fields[k] for k in keys] + [job_id],
        )
    con.close()


def get_job(job_id):
    con = _connect()
    row = con.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    con.close()
    return dict(row) if row else None


def list_jobs(dataset_id=None, limit=100):
    con = _connect()
    if dataset_id:
        rows = con.execute(
            "SELECT * FROM jobs WHERE dataset_id=? ORDER BY submitted_at DESC, rowid DESC LIMIT ?",
            (dataset_id, limit),
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT * FROM jobs ORDER BY submitted_at DESC, rowid DESC LIMIT ?", (limit,)
        ).fetchall()
    con.close()
    return [dict(r) for r in rows]


def latest_job(dataset_id, task):
    con = _connect()
    row = con.execute(
        "SELECT * FROM jobs WHERE dataset_id=? AND task=? ORDER BY rowid DESC LIMIT 1",
        (dataset_id, task),
    ).fetchone()
    con.close()
    return dict(row) if row else None


def job_summary(job):
    if not job:
        return None
    raw = job.get("summary_json")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        return None


# --------------------------------------------------------------------------
# Local storage
# --------------------------------------------------------------------------
def raw_dir(dataset_id):
    d = STORE_DIR / "raw" / dataset_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def results_dir(job_id):
    if STORAGE_BACKEND in ("gcs", "s3"):
        import cloud

        return cloud.object_uri(f"results/{job_id}")
    d = STORE_DIR / "results" / job_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def upload_dataset(filename: str, data: bytes, name: str = None):
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", filename or "dataset")
    ext = Path(safe).suffix.lower().lstrip(".")
    fmt = {"parquet": "parquet", "csv": "csv", "json": "json", "ndjson": "json"}.get(ext)
    if fmt is None:
        raise ValueError("Unsupported file type. Please upload .csv, .json or .parquet")
    ds_id = new_id()
    if STORAGE_BACKEND in ("gcs", "s3"):
        import cloud

        target = cloud.upload_bytes(f"raw/{ds_id}/{safe}", data)
        path = target
    else:
        d = raw_dir(ds_id)
        target = d / safe
        target.write_bytes(data)
        path = str(target)
    con = _connect()
    with con:
        con.execute(
            "INSERT INTO datasets (id,name,filename,format,size_bytes,path,prepared_path,uploaded_at,status,info_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (ds_id, name or filename, safe, fmt, len(data), str(path), None, now_iso(), "uploaded", None),
        )
    con.close()
    # submit an inspection job automatically
    submit_job(ds_id, "inspect", {"size_bytes": len(data)})
    return ds_id


# --------------------------------------------------------------------------
# Local Spark runner
# --------------------------------------------------------------------------
def _spark_env():
    env = os.environ.copy()
    jdk = _DEFAULT_JDK if _DEFAULT_JDK.exists() else None
    if not env.get("JAVA_HOME") and jdk is not None:
        env["JAVA_HOME"] = str(jdk)
    if jdk is not None and not env.get("JAVA_HOME"):
        env["JAVA_HOME"] = str(jdk)
    if not env.get("HADOOP_HOME") and _DEFAULT_HADOOP.exists():
        env["HADOOP_HOME"] = str(_DEFAULT_HADOOP)
    if _DEFAULT_HADOOP.exists():
        env["PATH"] = str(_DEFAULT_HADOOP / "bin") + os.pathsep + env.get("PATH", "")
    if not env.get("SPARK_MASTER"):
        env["SPARK_MASTER"] = "local[*]"
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return env


def _watch_local(job_id, proc, output_dir, log_path):
    try:
        rc = proc.wait()
    except Exception as e:  # pragma: no cover
        update_job(job_id, status="failed", finished_at=now_iso(), error=str(e))
        return
    log_text = ""
    try:
        log_text = Path(log_path).read_text(encoding="utf-8", errors="replace")
    except Exception:
        pass
    if rc == 0:
        summary = None
        out_s = str(output_dir)
        try:
            if out_s.startswith(("s3a://", "s3://", "gs://")):
                import cloud

                summary = json.loads(cloud.read_bytes(f"results/{job_id}/summary.json").decode("utf-8"))
            else:
                sp = Path(output_dir) / "summary.json"
                if sp.exists():
                    summary = json.loads(sp.read_text(encoding="utf-8"))
        except Exception as e:
            update_job(job_id, status="failed", finished_at=now_iso(), error=f"summary could not be read: {e}")
            return
        update_job(
            job_id,
            status="completed",
            finished_at=now_iso(),
            summary_json=json.dumps(summary) if summary is not None else None,
            error=None,
        )
    else:
        tail = log_text[-3000:] if log_text else f"process exited with code {rc}"
        update_job(job_id, status="failed", finished_at=now_iso(), error=tail)


def submit_job(dataset_id, task, params=None, input_override=None):
    if task not in TASKS:
        raise ValueError(f"Unknown task: {task}")
    ds = get_dataset(dataset_id)
    if ds is None:
        raise ValueError("Dataset not found")
    params = dict(params or {})
    if task in PREPARED_TASKS and input_override is None and ds.get("prepared_path"):
        input_path = ds["prepared_path"]
        input_format = "parquet"
    elif input_override:
        input_path = input_override
        input_format = "parquet" if task in PREPARED_TASKS else ds["format"]
    else:
        input_path = ds["path"]
        input_format = ds["format"]

    job_id = new_id()
    out_dir = results_dir(job_id)
    params.setdefault("size_bytes", ds.get("size_bytes"))
    con = _connect()
    with con:
        con.execute(
            "INSERT INTO jobs (id,dataset_id,task,params_json,status,submitted_at,output_dir) VALUES (?,?,?,?,?,?,?)",
            (job_id, dataset_id, task, json.dumps(params), "queued", now_iso(), str(out_dir)),
        )
    con.close()

    if RUNNER_BACKEND == "dataproc":
        try:
            import cloud

            run_id = cloud.submit_job_cloud(
                job_id, TASKS[task]["script"], str(input_path), input_format, str(out_dir), params
            )
            update_job(job_id, run_ref=run_id)
        except Exception as e:
            update_job(job_id, status="failed", finished_at=now_iso(), error=f"failed to submit Dataproc job: {e}"[:4000])
        return job_id

    script = JOBS_DIR / TASKS[task]["script"]
    run_dir = RUNS_DIR / job_id
    run_dir.mkdir(parents=True, exist_ok=True)
    log_path = run_dir / "driver.log"
    logf = open(log_path, "w", encoding="utf-8")
    try:
        if RUNNER_BACKEND == "spark":
            import cloud

            cmd = cloud.spark_submit_cmd(script, str(input_path), input_format, str(out_dir), params)
            proc = subprocess.Popen(cmd, cwd=str(JOBS_DIR), stdout=logf, stderr=subprocess.STDOUT, env=cloud.spark_env())
        elif LOCAL_RUNNER == "wsl":
            cmd = [
                "wsl", "-d", WSL_DISTRO, "--", "env",
                f"SPARK_MASTER={LOCAL_SPARK_MASTER}",
                f"PYSPARK_PYTHON={WSL_PYTHON}",
                "PYSPARK_SUBMIT_ARGS=--driver-memory 4g pyspark-shell",
                WSL_PYTHON, _wsl_path(script),
                "--input", _wsl_path(input_path),
                "--format", input_format,
                "--output", _wsl_path(out_dir),
                "--params", json.dumps(params),
            ]
            proc = subprocess.Popen(cmd, cwd=str(JOBS_DIR), stdout=logf, stderr=subprocess.STDOUT)
        else:
            cmd = [
                sys.executable, str(script),
                "--input", str(input_path),
                "--format", input_format,
                "--output", str(out_dir),
                "--params", json.dumps(params),
            ]
            proc = subprocess.Popen(cmd, cwd=str(JOBS_DIR), stdout=logf, stderr=subprocess.STDOUT, env=_spark_env())
        update_job(job_id, status="running", started_at=now_iso(), run_ref=str(proc.pid))
        t = threading.Thread(target=_watch_local, args=(job_id, proc, out_dir, log_path), daemon=True)
        t.start()
    except Exception as e:
        logf.close()
        update_job(job_id, status="failed", finished_at=now_iso(), error=f"failed to launch Spark job: {e}")
    return job_id


def refresh_active_jobs():
    """Poll the cloud runner for active jobs (local jobs are updated by monitor threads)."""
    if RUNNER_BACKEND == "dataproc":
        try:
            import cloud

            cloud.refresh_active_jobs()
        except Exception:
            pass


def list_artifacts(job, max_size=5_000_000):
    """List human-readable artifacts produced by a job.

    Returns a list of {"rel": relative path, "size": bytes}.
    """
    job_id = job["id"]
    if STORAGE_BACKEND in ("gcs", "s3"):
        import cloud

        prefix = f"results/{job_id}/"
        out = []
        for name, size in cloud.list_blobs(prefix):
            rel = name[len(prefix):]
            if not rel or size <= 0 or size > max_size or "_SUCCESS" in name or name.endswith(".crc"):
                continue
            out.append({"rel": rel, "size": size})
        return sorted(out, key=lambda x: x["rel"])
    out_dir = Path(job["output_dir"])
    out = []
    if out_dir.exists():
        for p in sorted(out_dir.rglob("*")):
            if p.is_file() and 0 < p.stat().st_size <= max_size and "_SUCCESS" not in p.name and "crc" not in p.name.lower():
                out.append({"rel": str(p.relative_to(out_dir)).replace("\\", "/"), "size": p.stat().st_size})
    return out


def read_artifact(job, rel) -> bytes:
    """Read one artifact file produced by a job."""
    if STORAGE_BACKEND in ("gcs", "s3"):
        import cloud

        return cloud.read_bytes(f"results/{job['id']}/{rel}")
    return (Path(job["output_dir"]) / rel).read_bytes()


if __name__ == "__main__":
    init_db()
    print("DB initialised at", DB_PATH)

