"""Cloud adapters for the service.

Two object-storage backends are supported (STORAGE_BACKEND):
  - "gcs"  : Google Cloud Storage           (env: GCS_BUCKET, GCP_PROJECT)
  - "s3"   : S3-compatible storage, e.g. DigitalOcean Spaces
             (env: S3_ENDPOINT, S3_REGION, S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY)

Three job runners are supported (RUNNER_BACKEND, handled in backend.submit_job):
  - "local"    : local Spark (Windows/WSL) for development
  - "dataproc" : Google Cloud Dataproc
  - "spark"    : Spark Standalone cluster via spark-submit (DigitalOcean Droplets)

Spark Standalone settings (RUNNER_BACKEND=spark):
  SPARK_HOME=/opt/spark, SPARK_MASTER_URL=spark://<private-ip>:7077, SPARK_SUBMIT=/opt/spark/bin/spark-submit
"""
import json
import os
from pathlib import Path

STORAGE_BACKEND = os.environ.get("STORAGE_BACKEND", "local")
RUNNER_BACKEND = os.environ.get("RUNNER_BACKEND", "local")

# ---------- GCS (Google Cloud) ----------
PROJECT = os.environ.get("GCP_PROJECT", "")
REGION = os.environ.get("GCP_REGION", "us-central1")
BUCKET = os.environ.get("GCS_BUCKET", "")
CLUSTER = os.environ.get("DATAPROC_CLUSTER", "spark-service")
IMAGE_VERSION = os.environ.get("DATAPROC_IMAGE", "2.2-debian12")
MASTER_MACHINE = os.environ.get("DATAPROC_MASTER_MACHINE", "e2-standard-2")
WORKER_MACHINE = os.environ.get("DATAPROC_WORKER_MACHINE", "e2-standard-2")
CODE_PREFIX = os.environ.get("GCS_CODE_PREFIX", "code")

# ---------- S3 / DigitalOcean Spaces ----------
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "")
S3_REGION = os.environ.get("S3_REGION", "")
S3_BUCKET = os.environ.get("S3_BUCKET", "")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "")

# ---------- Spark Standalone runner ----------
SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
SPARK_MASTER_URL = os.environ.get("SPARK_MASTER_URL", "")
SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT", str(Path(SPARK_HOME) / "bin" / "spark-submit"))

ENABLED = STORAGE_BACKEND in ("gcs", "s3") or RUNNER_BACKEND in ("dataproc", "spark")

_gcs_client = None
_s3_client = None


# ---------------------------------------------------------------------------
# credentials / clients
# ---------------------------------------------------------------------------
def _credentials():
    """GCP: use GCP_ACCESS_TOKEN when provided (local dev), else ADC."""
    tok = os.environ.get("GCP_ACCESS_TOKEN")
    if tok:
        from google.oauth2.credentials import Credentials

        return Credentials(token=tok)
    return None


def storage_client():
    global _gcs_client
    if _gcs_client is None:
        from google.cloud import storage

        _gcs_client = storage.Client(project=PROJECT or None, credentials=_credentials())
    return _gcs_client


def s3_client():
    global _s3_client
    if _s3_client is None:
        import boto3
        from botocore.config import Config

        _s3_client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT or None,
            region_name=S3_REGION or None,
            aws_access_key_id=S3_ACCESS_KEY or None,
            aws_secret_access_key=S3_SECRET_KEY or None,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )
    return _s3_client


def gcs_uri(rel):
    return f"gs://{BUCKET}/{rel.lstrip('/')}"


def object_uri(rel):
    """Spark-readable URI of an object in the configured cloud storage."""
    if STORAGE_BACKEND == "s3":
        return f"s3a://{S3_BUCKET}/{rel.lstrip('/')}"
    if STORAGE_BACKEND == "gcs":
        return gcs_uri(rel)
    return rel


# ---------------------------------------------------------------------------
# Cloud Storage (dispatch: GCS or S3-compatible)
# ---------------------------------------------------------------------------
def upload_bytes(rel, data: bytes, content_type=None):
    rel = rel.lstrip("/")
    if STORAGE_BACKEND == "s3":
        extra = {"ContentType": content_type} if content_type else {}
        s3_client().put_object(Bucket=S3_BUCKET, Key=rel, Body=data, **extra)
        return object_uri(rel)
    blob = storage_client().bucket(BUCKET).blob(rel)
    if len(data) > 4 * 1024 * 1024:
        blob.chunk_size = 4 * 1024 * 1024
    blob.upload_from_string(data, content_type=content_type)
    return gcs_uri(rel)


def upload_file(rel, local_path, content_type=None):
    rel = rel.lstrip("/")
    if STORAGE_BACKEND == "s3":
        extra = {"ContentType": content_type} if content_type else {}
        s3_client().upload_file(str(local_path), S3_BUCKET, rel, ExtraArgs=extra)
        return object_uri(rel)
    blob = storage_client().bucket(BUCKET).blob(rel)
    blob.upload_from_filename(str(local_path), content_type=content_type)
    return gcs_uri(rel)


def read_bytes(rel) -> bytes:
    rel = rel.lstrip("/")
    if STORAGE_BACKEND == "s3":
        return s3_client().get_object(Bucket=S3_BUCKET, Key=rel)["Body"].read()
    return storage_client().bucket(BUCKET).blob(rel).download_as_bytes()


def exists(rel) -> bool:
    rel = rel.lstrip("/")
    if STORAGE_BACKEND == "s3":
        from botocore.exceptions import ClientError

        try:
            s3_client().head_object(Bucket=S3_BUCKET, Key=rel)
            return True
        except ClientError:
            return False
    return storage_client().bucket(BUCKET).blob(rel).exists()


def list_blobs(prefix):
    """Return [(key, size_bytes)] for all objects under prefix."""
    prefix = prefix.lstrip("/")
    out = []
    if STORAGE_BACKEND == "s3":
        paginator = s3_client().get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                out.append((obj["Key"], int(obj.get("Size", 0))))
        return out
    for b in storage_client().list_blobs(BUCKET, prefix=prefix):
        out.append((b.name, int(b.size or 0)))
    return out


# ---------------------------------------------------------------------------
# Google Cloud Dataproc runner
# ---------------------------------------------------------------------------
def _dataproc_clients():
    from google.cloud import dataproc_v1 as dp

    creds = _credentials()
    kwargs = {"credentials": creds} if creds is not None else {}
    try:
        jc = dp.JobControllerClient(region=REGION, **kwargs)
        cc = dp.ClusterControllerClient(region=REGION, **kwargs)
    except TypeError:
        opts = {"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"}
        jc = dp.JobControllerClient(client_options=opts, **kwargs)
        cc = dp.ClusterControllerClient(client_options=opts, **kwargs)
    return jc, cc


STATE_MAP = {
    "PENDING": "queued",
    "SETUP_DONE": "running",
    "RUNNING": "running",
    "DONE": "completed",
    "ERROR": "failed",
    "CANCELLED": "failed",
    "CANCEL_PENDING": "running",
    "CANCEL_STARTED": "running",
}


def upload_code(jobs_dir):
    """Upload all PySpark job scripts to gs://<bucket>/code/ (Dataproc only)."""
    uploaded = []
    for p in sorted(Path(jobs_dir).glob("*.py")):
        upload_bytes(f"{CODE_PREFIX}/{p.name}", p.read_bytes())
        uploaded.append(p.name)
    return uploaded


def submit_job_cloud(job_id, script_name, input_uri, fmt, output_uri, params):
    """Submit a PySpark job to Dataproc and return the Dataproc job id."""
    from google.cloud import dataproc_v1 as dp

    jc, _ = _dataproc_clients()
    dataproc_job_id = f"app-{job_id}"
    job = dp.Job(
        placement=dp.JobPlacement(cluster_name=CLUSTER),
        pyspark_job=dp.PySparkJob(
            main_python_file_uri=gcs_uri(f"{CODE_PREFIX}/{script_name}"),
            python_file_uris=[gcs_uri(f"{CODE_PREFIX}/common.py")],
            args=[
                "--input", str(input_uri),
                "--format", fmt,
                "--output", str(output_uri),
                "--params", json.dumps(params or {}),
            ],
        ),
        reference=dp.JobReference(job_id=dataproc_job_id),
    )
    resp = jc.submit_job(project_id=PROJECT, region=REGION, job=job)
    return resp.reference.job_id


def get_dataproc_job(job_id):
    jc, _ = _dataproc_clients()
    j = jc.get_job(project_id=PROJECT, region=REGION, job_id=job_id)
    state = j.status.state
    state_name = state.name if hasattr(state, "name") else str(state).split(".")[-1]
    return state_name, j.status.details or "", j


def refresh_active_jobs():
    """Poll Dataproc for queued/running jobs and update the metadata DB."""
    import backend as be

    for job in be.list_jobs(limit=100):
        if job["status"] not in ("queued", "running"):
            continue
        run_id = job.get("run_ref")
        if not run_id:
            continue
        try:
            state_name, details, _ = get_dataproc_job(run_id)
        except Exception as e:
            be.update_job(job["id"], error=f"status poll failed: {e}"[-500:])
            continue
        mapped = STATE_MAP.get(state_name, "running")
        if mapped == "completed":
            summary = None
            err = None
            try:
                raw = read_bytes(f"results/{job['id']}/summary.json")
                summary = json.loads(raw.decode("utf-8"))
            except Exception as e:
                err = f"job completed but summary.json could not be read: {e}"
            be.update_job(job["id"], status="completed", finished_at=be.now_iso(),
                          summary_json=json.dumps(summary) if summary is not None else None, error=err)
        elif mapped == "failed":
            be.update_job(job["id"], status="failed", finished_at=be.now_iso(),
                          error=(details or f"Dataproc job finished with state {state_name}")[-4000:])
        elif mapped == "running" and job["status"] != "running":
            be.update_job(job["id"], status="running", started_at=be.now_iso())


# ---------------------------------------------------------------------------
# Spark Standalone runner (spark-submit on the master node)
# ---------------------------------------------------------------------------
def spark_submit_cmd(script_path, input_uri, fmt, output_uri, params):
    master = os.environ.get("SPARK_MASTER_URL", SPARK_MASTER_URL)
    return [
        SPARK_SUBMIT,
        "--master", master,
        str(script_path),
        "--input", str(input_uri),
        "--format", fmt,
        "--output", str(output_uri),
        "--params", json.dumps(params or {}),
    ]


def spark_env():
    env = os.environ.copy()
    env["SPARK_HOME"] = SPARK_HOME
    env["PATH"] = str(Path(SPARK_HOME) / "bin") + os.pathsep + env.get("PATH", "")
    return env
