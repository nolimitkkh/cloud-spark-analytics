"""Streamlit UI for the Cloud-Based Parallel Data Processing Service."""
import json
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import streamlit as st

import backend as be

be.init_db()

st.set_page_config(page_title="Cloud Spark Analytics", page_icon="⚡", layout="wide")

ICON = {"queued": "🕒", "running": "⏳", "completed": "✅", "failed": "❌"}
PAGES = ["📤 Upload & Inspect", "🧹 Prepare", "📊 Analytics", "🕒 Jobs & History", "📁 Results"]


# ----------------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------------
def fmt_bytes(n):
    try:
        n = float(n or 0)
    except Exception:
        return "-"
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n < 1024 or unit == "TB":
            return f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n:.1f} TB"


def fmt_duration(job):
    try:
        if not job.get("started_at") or not job.get("finished_at"):
            return "-"
        a = datetime.fromisoformat(job["started_at"])
        b = datetime.fromisoformat(job["finished_at"])
        return f"{(b - a).total_seconds():.1f}s"
    except Exception:
        return "-"


def short_time(ts):
    if not ts:
        return "-"
    try:
        return datetime.fromisoformat(ts).strftime("%m-%d %H:%M:%S")
    except Exception:
        return str(ts)


def status_badge(status):
    return f"{ICON.get(status, '')} {status}"


def get_columns_for_dataset(ds):
    """Column names from the latest completed inspect job (or empty list)."""
    job = be.latest_job(ds["id"], "inspect")
    s = be.job_summary(job)
    if s and s.get("columns"):
        return [c["name"] for c in s["columns"]], s
    return [], None


def active_jobs():
    return [j for j in be.list_jobs(limit=30) if j["status"] in ("queued", "running")]


# ----------------------------------------------------------------------------
# result renderers
# ----------------------------------------------------------------------------
def render_preparation(summary):
    before = summary.get("before") or {}
    after = summary.get("after") or {}
    cols = before.get("columns") or []

    c = st.columns(5)
    c[0].metric("Rows before", f"{before.get('rows', 0):,}")
    c[1].metric("Rows after", f"{after.get('rows', 0):,}")
    c[2].metric("Columns", f"{before.get('cols', 0)}")
    c[3].metric("Rows removed", f"{after.get('rows_removed_total', 0):,}")
    c[4].metric("Source size", fmt_bytes(summary.get("source_size_bytes")))

    st.markdown("##### Data profile / measures (computed with Spark)")
    if cols:
        df = pd.DataFrame(cols)
        show_cols = ["name", "dtype", "null_count", "null_pct", "distinct_count", "min", "max", "mean", "median", "stddev"]
        for k in show_cols:
            if k not in df.columns:
                df[k] = None
        df = df[show_cols].rename(
            columns={
                "name": "column",
                "dtype": "type",
                "null_count": "nulls",
                "null_pct": "null %",
                "distinct_count": "distinct",
            }
        )
        st.dataframe(df, use_container_width=True, hide_index=True)
        miss = df[df["nulls"] > 0][["column", "null %"]]
        if not miss.empty:
            st.markdown("**Missing values (% of rows) per column**")
            st.bar_chart(miss.set_index("column")["null %"])
        dt = before.get("dtypes_summary") or {}
        if dt:
            st.caption("Column type summary: " + ", ".join(f"{k}: {v}" for k, v in dt.items()))

    ops = summary.get("operations") or []
    if ops:
        st.markdown("##### Applied operations")
        rows = []
        for op in ops:
            det = op.get("details") or {}
            if op["operation"] == "rename_columns":
                det_txt = f"{len(det)} columns renamed to snake_case" if isinstance(det, dict) else str(det)
            elif op["operation"] == "fill_missing":
                filled = det.get("filled", {}) if isinstance(det, dict) else {}
                det_txt = "; ".join(f"{k}: {v.get('method')}={v.get('value')} ({v.get('count')})" for k, v in filled.items()) or "nothing to fill"
            elif op["operation"] == "derive_features":
                det_txt = "added: " + ", ".join(det.get("added_columns", [])) if isinstance(det, dict) else str(det)
            else:
                det_txt = json.dumps(det, default=str) if isinstance(det, (dict, list)) else str(det)
            rows.append(
                {
                    "operation": op["operation"],
                    "details": det_txt[:300],
                    "rows before": op.get("rows_before"),
                    "rows after": op.get("rows_after"),
                    "rows removed": op.get("rows_removed"),
                }
            )
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    st.markdown("##### Prepared data summary")
    nulls = after.get("nulls") or {}
    remaining = {k: v for k, v in nulls.items() if v.get("null_count", 0) > 0}
    if remaining:
        st.dataframe(
            pd.DataFrame([{"column": k, **v} for k, v in remaining.items()]),
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.success("No missing values remain in the prepared dataset.")
    prev = summary.get("preview") or []
    if prev:
        st.markdown("**Preview of prepared data (first rows)**")
        st.dataframe(pd.DataFrame(prev), use_container_width=True)
    if summary.get("prepared_path"):
        st.caption(f"Prepared Parquet stored at: `{summary['prepared_path']}`")


def render_inspect(summary):
    c = st.columns(4)
    c[0].metric("Rows", f"{summary.get('rows', 0):,}")
    c[1].metric("Columns", f"{summary.get('cols', 0)}")
    c[2].metric("Size", fmt_bytes(summary.get("size_bytes")))
    cols = summary.get("columns") or []
    if cols:
        df = pd.DataFrame(cols)[["name", "dtype", "null_count", "null_pct", "distinct_count"]]
        df.columns = ["column", "type", "nulls", "null %", "distinct"]
        st.markdown("##### Schema & column profile")
        st.dataframe(df, use_container_width=True, hide_index=True)
    prev = summary.get("preview") or []
    if prev:
        st.markdown("##### Preview (first 10 rows)")
        st.dataframe(pd.DataFrame(prev), use_container_width=True)


def render_supervised(summary):
    m = summary.get("metrics") or {}
    cols = st.columns(min(5, max(1, len(m))))
    for i, (k, v) in enumerate(m.items()):
        val = f"{v}" if not isinstance(v, (int, float)) else (f"{v:.4f}" if isinstance(v, float) else f"{v}")
        cols[i % len(cols)].metric(k, val)
    st.caption(
        f"Model: **{summary.get('model')}** | target: **{summary.get('target')}** | rows used: {summary.get('rows_used', 0):,} "
        f"(train {summary.get('train_rows', 0):,} / test {summary.get('test_rows', 0):,})"
    )
    st.markdown("**Features:** " + ", ".join(summary.get("features") or []))
    cm = summary.get("confusion_matrix")
    if cm:
        labels = cm.get("labels") or []
        mat = cm.get("matrix") or []
        if labels and mat:
            df = pd.DataFrame(mat, index=[f"actual {l}" for l in labels], columns=[f"pred {l}" for l in labels])
            st.markdown("##### Confusion matrix (test set)")
            st.dataframe(df, use_container_width=True)
    tm = summary.get("target_distribution")
    if tm:
        st.markdown("##### Target distribution (rows used)")
        st.dataframe(pd.DataFrame([{"label": k, "count": v} for k, v in tm.items()]), hide_index=True)
    imp = summary.get("feature_importances")
    if imp:
        st.markdown("##### Top feature importances")
        df = pd.DataFrame(imp).set_index("feature")
        st.bar_chart(df["importance"])
    sp = summary.get("sample_predictions") or []
    if sp:
        st.markdown("##### Sample predictions")
        st.dataframe(pd.DataFrame(sp), use_container_width=True, hide_index=True)
    if summary.get("model_saved"):
        st.caption(f"Model stored at: `{summary.get('model_path')}`")


def render_kmeans(summary):
    c = st.columns(4)
    c[0].metric("k (clusters)", summary.get("k"))
    c[1].metric("Silhouette", summary.get("silhouette") if summary.get("silhouette") is not None else "-")
    c[2].metric("Inertia (training cost)", summary.get("inertia_training_cost"))
    c[3].metric("Rows used", f"{summary.get('rows_used', 0):,}")
    st.caption("Features: " + ", ".join(summary.get("features") or []))
    prof = summary.get("cluster_profile") or []
    if prof:
        rows = []
        for p in prof:
            r = {k: v for k, v in p.items() if k != "center_scaled"}
            rows.append(r)
        df = pd.DataFrame(rows)
        st.markdown("##### Cluster profiles (original units)")
        st.dataframe(df, use_container_width=True, hide_index=True)
        st.bar_chart(df.set_index("cluster")["count"])
    if summary.get("model_saved"):
        st.caption(f"Model stored at: `{summary.get('model_path')}`")


def render_fpgrowth(summary):
    c = st.columns(4)
    c[0].metric("Transactions used", f"{summary.get('transactions_used', 0):,}")
    c[1].metric("Rules found", f"{summary.get('rules_total', 0):,}")
    c[2].metric("min support", summary.get("min_support"))
    c[3].metric("min confidence", summary.get("min_confidence"))
    st.caption(f"Items built from: {summary.get('mode')} trip attributes")
    rules = summary.get("top_rules") or []
    if rules:
        rows = [
            {
                "antecedent": " + ".join(r["antecedent"]),
                "consequent": " + ".join(r["consequent"]),
                "confidence": r["confidence"],
                "lift": r["lift"],
                "support": r["support"],
            }
            for r in rules
        ]
        st.markdown("##### Top association rules (by confidence, lift)")
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    itemsets = summary.get("top_itemsets") or []
    if itemsets:
        st.markdown("##### Most frequent itemsets")
        st.dataframe(
            pd.DataFrame([{"items": " + ".join(i["items"]), "freq": i["freq"]} for i in itemsets]),
            use_container_width=True,
            hide_index=True,
        )


def render_timeagg(summary):
    hourly = summary.get("hourly") or []
    daily = summary.get("daily") or []
    peak = summary.get("peak_hour") or {}
    busiest = summary.get("busiest_day") or {}
    c = st.columns(3)
    c[0].metric("Peak hour", f"{peak.get('hour', '-')}:00" if peak else "-")
    c[1].metric("Trips at peak hour", f"{peak.get('trips', 0):,}" if peak else "-")
    c[2].metric("Busiest day", f"{busiest.get('date', '-')}" if busiest else "-")
    if hourly:
        df = pd.DataFrame(hourly)
        st.markdown("##### Trips by hour of day")
        st.bar_chart(df.set_index("hour")["trips"])
        avg_cols = [c for c in df.columns if c.startswith("avg_")]
        if avg_cols:
            st.markdown("##### Average values by hour of day")
            st.line_chart(df.set_index("hour")[avg_cols])
        with st.expander("Hourly table"):
            st.dataframe(df, use_container_width=True, hide_index=True)
    if daily:
        df = pd.DataFrame(daily)
        df["date"] = pd.to_datetime(df["date"])
        st.markdown("##### Trips per day")
        st.line_chart(df.set_index("date")["trips"])
        with st.expander("Daily table"):
            st.dataframe(df, use_container_width=True, hide_index=True)
    hm = summary.get("heatmap")
    if hm:
        dows = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
        matrix = pd.DataFrame(hm["counts"], index=dows, columns=[f"{h:02d}" for h in hm["hours"]])
        st.markdown("##### Heatmap: trips by day-of-week × hour")
        try:
            st.dataframe(matrix.style.background_gradient(axis=None, cmap="Blues"), use_container_width=True)
        except Exception:
            st.dataframe(matrix, use_container_width=True)


def render_summary(task, summary):
    if not summary:
        st.info("No summary available for this job.")
        return
    if task == "inspect" or summary.get("type") == "inspect":
        render_inspect(summary)
    elif task == "prepare" or summary.get("type") == "preparation":
        render_preparation(summary)
    elif task == "classification" or str(summary.get("type", "")).startswith("supervised"):
        render_supervised(summary)
    elif task == "kmeans" or summary.get("type") == "kmeans":
        render_kmeans(summary)
    elif task == "fpgrowth" or summary.get("type") == "fpgrowth":
        render_fpgrowth(summary)
    elif task == "timeagg" or summary.get("type") == "time_aggregation":
        render_timeagg(summary)
    else:
        st.json(summary)


# ----------------------------------------------------------------------------
# sidebar
# ----------------------------------------------------------------------------
page = st.sidebar.radio("Navigation", PAGES)
st.sidebar.markdown("---")
datasets = be.list_datasets()
if "selected_dataset" not in st.session_state:
    st.session_state["selected_dataset"] = datasets[0]["id"] if datasets else None

ds_ids = [d["id"] for d in datasets]
if st.session_state["selected_dataset"] not in ds_ids:
    st.session_state["selected_dataset"] = ds_ids[0] if ds_ids else None

if datasets:
    labels = {d["id"]: f"{d['name']}  [{d['id']}]" for d in datasets}
    current_idx = ds_ids.index(st.session_state["selected_dataset"]) if st.session_state["selected_dataset"] in ds_ids else 0
    chosen = st.sidebar.selectbox("Active dataset", ds_ids, index=current_idx, format_func=lambda i: labels.get(i, i))
    st.session_state["selected_dataset"] = chosen
    ds = be.get_dataset(chosen)
    prep = "✅ prepared" if ds.get("prepared_path") else "— not prepared"
    st.sidebar.caption(f"Format: {ds['format']} | Size: {fmt_bytes(ds['size_bytes'])}\n\nPrepared data: {prep}")
else:
    st.sidebar.caption("No datasets yet. Upload one first.")

active = active_jobs()
if active:
    st.sidebar.warning(f"{len(active)} job(s) queued/running")
auto_refresh = st.sidebar.checkbox("Auto-refresh while jobs run", value=True)

st.sidebar.markdown("---")
st.sidebar.caption("Cloud-Based Parallel Data Processing Service\n\nApache Spark on the cloud")

ds = be.get_dataset(st.session_state["selected_dataset"]) if st.session_state.get("selected_dataset") else None


# ----------------------------------------------------------------------------
# page: upload & inspect
# ----------------------------------------------------------------------------
if page == PAGES[0]:
    st.title("📤 Upload & Inspect")
    st.caption("Upload a CSV, JSON or Parquet dataset. It is stored in cloud storage and inspected by a Spark job.")
    up = st.file_uploader("Choose a dataset file", type=["csv", "json", "parquet"])
    if up is not None:
        if st.button("Upload dataset", type="primary"):
            with st.spinner("Uploading dataset to storage..."):
                ds_id = be.upload_dataset(up.name, up.getvalue())
                st.session_state["selected_dataset"] = ds_id
            st.success(f"Uploaded dataset {up.name} — inspection job submitted.")
            st.rerun()
    if ds is None:
        st.info("No dataset selected yet. Upload one above.")
    else:
        st.markdown(f"### Active dataset: `{ds['name']}`")
        st.write(
            f"- **ID:** `{ds['id']}`\n- **Format:** {ds['format']}\n- **Size:** {fmt_bytes(ds['size_bytes'])}\n"
            f"- **Storage path:** `{ds['path']}`\n- **Uploaded:** {short_time(ds['uploaded_at'])}"
        )
        inspect_job = be.latest_job(ds["id"], "inspect")
        if inspect_job:
            st.markdown("#### Inspection job")
            st.write(f"Job `{inspect_job['id']}` — **{status_badge(inspect_job['status'])}**")
            if inspect_job["status"] == "failed":
                st.error(inspect_job.get("error") or "inspection failed")
            elif inspect_job["status"] == "completed":
                render_inspect(be.job_summary(inspect_job) or {})
            else:
                st.info("Inspection is running. The page refreshes automatically when auto-refresh is enabled.")
        with st.expander("All datasets"):
            rows = [
                {
                    "id": d["id"],
                    "name": d["name"],
                    "format": d["format"],
                    "size": fmt_bytes(d["size_bytes"]),
                    "uploaded": short_time(d["uploaded_at"]),
                    "prepared": "yes" if d.get("prepared_path") else "no",
                }
                for d in datasets
            ]
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


# ----------------------------------------------------------------------------
# page: prepare
# ----------------------------------------------------------------------------
elif page == PAGES[1]:
    st.title("🧹 Data Preparation")
    st.caption("Spark computes the data profile (≥5 measures), applies your cleaning operations and saves prepared Parquet data.")
    if ds is None:
        st.info("Upload a dataset first.")
    else:
        cols, inspect_summary = get_columns_for_dataset(ds)
        if not cols:
            inspect_job = be.latest_job(ds["id"], "inspect")
            st.info("Waiting for the inspection job to finish before showing the preparation form...")
            if inspect_job:
                st.write(f"Inspection job `{inspect_job['id']}` — **{status_badge(inspect_job['status'])}**")
                if inspect_job["status"] == "failed":
                    st.error(inspect_job.get("error") or "inspection failed")
        else:
            taxi = all(c in cols for c in ["fare_amount", "trip_distance", "tip_amount"])
            with st.form("prepare_form"):
                c1, c2 = st.columns([1, 1.3])
                with c1:
                    st.markdown("**Cleaning operations**")
                    op_rename = st.checkbox("Normalize column names (snake_case)", True)
                    op_dup = st.checkbox("Drop duplicate rows", True)
                    op_fill = st.checkbox("Fill missing values (numeric → median, text → 'Unknown')", True)
                    op_drop_miss = st.checkbox("Drop rows with missing values", False)
                    op_derive = st.checkbox("Add derived features (time parts + taxi features when applicable)", True)
                with c2:
                    st.markdown("**Range filters (optional)**")
                    fcols = ["(none)"] + cols
                    defaults = [("fare_amount", "0", "500"), ("trip_distance", "0.01", "200"), ("tip_amount", "0", "200")]
                    if not taxi:
                        defaults = [(cols[0], "", ""), ("(none)", "", ""), ("(none)", "", "")]
                    filter_rows = []
                    for i in range(3):
                        fc, fmin, fmax = defaults[i]
                        cc = st.columns([1.4, 0.7, 0.7])
                        idx = fcols.index(fc) if fc in fcols else 0
                        chosen = cc[0].selectbox(f"Column {i + 1}", fcols, index=idx, key=f"pf_col_{i}")
                        mn = cc[1].text_input(f"Min {i + 1}", value=fmin, key=f"pf_min_{i}")
                        mx = cc[2].text_input(f"Max {i + 1}", value=fmax, key=f"pf_max_{i}")
                        if chosen != "(none)" and (mn.strip() != "" or mx.strip() != ""):
                            filter_rows.append((chosen, mn.strip(), mx.strip()))
                submitted = st.form_submit_button("Run preparation job", type="primary")
            if submitted:
                ops = []
                if op_rename:
                    ops.append({"type": "rename_columns"})
                for colname, mn, mx in filter_rows:
                    op = {"type": "filter_range", "column": colname}
                    # after rename the columns are snake_case; map the raw name too
                    try:
                        op["min"] = float(mn) if mn != "" else None
                        op["max"] = float(mx) if mx != "" else None
                    except ValueError:
                        st.warning(f"Invalid min/max for {colname}, filter skipped")
                        continue
                    ops.append(op)
                if op_fill:
                    ops.append({"type": "fill_missing"})
                if op_drop_miss:
                    ops.append({"type": "drop_missing"})
                if op_dup:
                    ops.append({"type": "drop_duplicates"})
                if op_derive:
                    ops.append({"type": "derive_features"})
                job_id = be.submit_job(ds["id"], "prepare", {"operations": ops, "size_bytes": ds["size_bytes"]})
                st.success(f"Preparation job `{job_id}` submitted.")
                st.rerun()

            job = be.latest_job(ds["id"], "prepare")
            if job:
                st.markdown("---")
                st.markdown(f"### Latest preparation job `{job['id']}` — {status_badge(job['status'])}")
                if job["status"] == "completed":
                    summary = be.job_summary(job) or {}
                    # remember prepared path on the dataset record
                    if summary.get("prepared_path") and ds.get("prepared_path") != summary.get("prepared_path"):
                        be.update_dataset(ds["id"], prepared_path=summary["prepared_path"], status="prepared")
                    render_preparation(summary)
                    if not ds.get("prepared_path"):
                        st.rerun()
                elif job["status"] == "failed":
                    st.error(job.get("error") or "preparation failed")
                else:
                    st.info("Job is running — this page refreshes automatically when auto-refresh is on.")

                with st.expander("Column names (from inspection)"):
                    st.write(", ".join(f"`{c}`" for c in cols))


# ----------------------------------------------------------------------------
# page: analytics
# ----------------------------------------------------------------------------
elif page == PAGES[2]:
    st.title("📊 Spark Analytics & Machine Learning")
    if ds is None:
        st.info("Upload a dataset first.")
    elif not ds.get("prepared_path"):
        st.warning("This dataset has no prepared data yet. Go to **🧹 Prepare** and run the preparation job first.")
    else:
        st.caption(f"All tasks read the prepared dataset from `{ds['prepared_path']}` and save outputs to cloud storage.")
        prep_job = be.latest_job(ds["id"], "prepare")
        prep_cols = []
        if prep_job:
            sp = be.job_summary(prep_job) or {}
            prep_cols = [c["name"] for c in (sp.get("before") or {}).get("columns", [])]
        # column names can change after renaming; use prepared preview keys if available
        prev = (be.job_summary(prep_job) or {}).get("preview") or []
        if prev:
            prep_cols = list(prev[0].keys())

        # ---------------- supervised ----------------
        with st.expander("1️⃣ Supervised learning — classification / regression (Spark MLlib)", expanded=True):
            target_options = [c for c in prep_cols if c != "event_date"]
            default_target = "tipped" if "tipped" in prep_cols else (target_options[-1] if target_options else "(auto)")
            with st.form("form_cls"):
                cc = st.columns(3)
                target = cc[0].selectbox("Target column", ["(auto)"] + target_options, index=([" (auto)".strip()] + target_options).index(default_target) if default_target in target_options else 0)
                num_trees = cc[1].number_input("numTrees", 10, 200, 50, step=10)
                max_depth = cc[2].number_input("maxDepth", 2, 12, 6)
                cc2 = st.columns(3)
                max_rows = cc2[0].number_input("max training rows (sampled)", 10000, 20000000, 300000, step=50000)
                cc2[1].caption("Uses RandomForestClassifier for classification, LinearRegression for continuous targets.")
                go_cls = st.form_submit_button("Run supervised task", type="primary")
            if go_cls:
                params = {"num_trees": int(num_trees), "max_depth": int(max_depth), "max_rows": int(max_rows)}
                if target != "(auto)":
                    params["target"] = target
                jid = be.submit_job(ds["id"], "classification", params)
                st.success(f"Job `{jid}` submitted.")
                st.rerun()
            j = be.latest_job(ds["id"], "classification")
            if j:
                st.markdown(f"Latest job `{j['id']}` — {status_badge(j['status'])}")
                if j["status"] == "completed":
                    render_supervised(be.job_summary(j) or {})
                elif j["status"] == "failed":
                    st.error((j.get("error") or "")[-1200:])

        # ---------------- kmeans ----------------
        with st.expander("2️⃣ Unsupervised learning — K-Means clustering (Spark MLlib)"):
            with st.form("form_km"):
                cc = st.columns(3)
                k = cc[0].number_input("Number of clusters (k)", 2, 12, 4)
                max_iter = cc[1].number_input("maxIter", 5, 50, 12)
                km_max_rows = cc[2].number_input("max rows (optional cap, 0 = all)", 0, 20000000, 0, step=100000)
                go_km = st.form_submit_button("Run K-Means task", type="primary")
            if go_km:
                params = {"k": int(k), "max_iter": int(max_iter)}
                if km_max_rows > 0:
                    params["max_rows"] = int(km_max_rows)
                jid = be.submit_job(ds["id"], "kmeans", params)
                st.success(f"Job `{jid}` submitted.")
                st.rerun()
            j = be.latest_job(ds["id"], "kmeans")
            if j:
                st.markdown(f"Latest job `{j['id']}` — {status_badge(j['status'])}")
                if j["status"] == "completed":
                    render_kmeans(be.job_summary(j) or {})
                elif j["status"] == "failed":
                    st.error((j.get("error") or "")[-1200:])

        # ---------------- fpgrowth ----------------
        with st.expander("3️⃣ Additional task — FP-Growth association rules (Spark MLlib)"):
            with st.form("form_fp"):
                cc = st.columns(3)
                min_sup = cc[0].number_input("minSupport", 0.001, 0.5, 0.02, step=0.005, format="%.3f")
                min_conf = cc[1].number_input("minConfidence", 0.05, 1.0, 0.4, step=0.05)
                fp_max = cc[2].number_input("max rows (sampled)", 100000, 20000000, 1000000, step=100000)
                st.caption("For taxi data each trip becomes a basket: distance bucket, time-of-day, weekday/weekend, passenger bucket, payment type, tipped, fare bucket.")
                go_fp = st.form_submit_button("Run FP-Growth task", type="primary")
            if go_fp:
                jid = be.submit_job(ds["id"], "fpgrowth", {"min_support": float(min_sup), "min_confidence": float(min_conf), "max_rows": int(fp_max)})
                st.success(f"Job `{jid}` submitted.")
                st.rerun()
            j = be.latest_job(ds["id"], "fpgrowth")
            if j:
                st.markdown(f"Latest job `{j['id']}` — {status_badge(j['status'])}")
                if j["status"] == "completed":
                    render_fpgrowth(be.job_summary(j) or {})
                elif j["status"] == "failed":
                    st.error((j.get("error") or "")[-1200:])

        # ---------------- time aggregation ----------------
        with st.expander("4️⃣ Additional task — Time-based aggregation (Spark SQL)"):
            with st.form("form_ta"):
                cc = st.columns(2)
                time_opts = ["(auto-detect)"] + [c for c in prep_cols if any(k in c.lower() for k in ("time", "date"))]
                tcol = cc[0].selectbox("Timestamp column", time_opts)
                cc[1].caption("Aggregates trips by hour of day and by date, and builds a weekday × hour heatmap.")
                go_ta = st.form_submit_button("Run time aggregation task", type="primary")
            if go_ta:
                params = {}
                if tcol != "(auto-detect)":
                    params["time_column"] = tcol
                jid = be.submit_job(ds["id"], "timeagg", params)
                st.success(f"Job `{jid}` submitted.")
                st.rerun()
            j = be.latest_job(ds["id"], "timeagg")
            if j:
                st.markdown(f"Latest job `{j['id']}` — {status_badge(j['status'])}")
                if j["status"] == "completed":
                    render_timeagg(be.job_summary(j) or {})
                elif j["status"] == "failed":
                    st.error((j.get("error") or "")[-1200:])


# ----------------------------------------------------------------------------
# page: jobs & history
# ----------------------------------------------------------------------------
elif page == PAGES[3]:
    st.title("🕒 Jobs & History")
    st.caption("Every submitted Spark job with its status, timestamps and error message (if any).")
    be.refresh_active_jobs()
    jobs = be.list_jobs(limit=200)
    if st.button("🔄 Refresh now"):
        be.refresh_active_jobs()
        st.rerun()
    if not jobs:
        st.info("No jobs submitted yet.")
    else:
        ds_names = {d["id"]: d["name"] for d in datasets}
        rows = []
        for j in jobs:
            rows.append(
                {
                    "job id": j["id"],
                    "submitted": short_time(j["submitted_at"]),
                    "dataset": ds_names.get(j["dataset_id"], j["dataset_id"]),
                    "task": be.TASKS.get(j["task"], {}).get("label", j["task"]),
                    "status": status_badge(j["status"]),
                    "started": short_time(j["started_at"]),
                    "finished": short_time(j["finished_at"]),
                    "duration": fmt_duration(j),
                    "error": (j.get("error") or "").splitlines()[-1][:70] if j.get("error") else "",
                }
            )
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True, height=380)

        st.markdown("#### Job details")
        jid = st.selectbox("Select a job", [j["id"] for j in jobs], format_func=lambda x: f"{x} — {be.TASKS.get(be.get_job(x)['task'], {}).get('label', '')}")
        job = be.get_job(jid)
        if job:
            cc = st.columns(4)
            cc[0].metric("Status", status_badge(job["status"]))
            cc[1].metric("Submitted", short_time(job["submitted_at"]))
            cc[2].metric("Started", short_time(job["started_at"]))
            cc[3].metric("Finished", short_time(job["finished_at"]))
            st.write(f"**Task:** {be.TASKS.get(job['task'], {}).get('label', job['task'])}  |  **Dataset:** `{job['dataset_id']}`  |  **Output dir:** `{job['output_dir']}`")
            if job["params_json"]:
                st.write("**Parameters:**")
                st.json(json.loads(job["params_json"]))
            if job["status"] == "failed":
                st.markdown("**Error message (tail of Spark driver log):**")
                st.code(job.get("error") or "", language="text")
            if job["status"] == "completed" and job["task"] == "inspect":
                s = be.job_summary(job) or {}
                st.success(f"Inspection completed: {s.get('rows', 0):,} rows × {s.get('cols', 0)} columns")
            if st.button("Open this job in Results"):
                st.session_state["selected_job"] = jid
                st.info("Now open the 📁 Results page from the sidebar (the job is preselected there).")


# ----------------------------------------------------------------------------
# page: results
# ----------------------------------------------------------------------------
elif page == PAGES[4]:
    st.title("📁 Results")
    st.caption("Inspect the outputs of completed jobs and download artifacts saved in cloud storage.")
    jobs = [j for j in be.list_jobs(limit=200) if j["status"] == "completed"]
    if not jobs:
        st.info("No completed jobs yet.")
    else:
        ds_names = {d["id"]: d["name"] for d in datasets}
        labels = {
            j["id"]: f"{be.TASKS.get(j['task'], {}).get('label', j['task'])} — {ds_names.get(j['dataset_id'], j['dataset_id'])} — {short_time(j['finished_at'])} [{j['id']}]"
            for j in jobs
        }
        ids = [j["id"] for j in jobs]
        default = st.session_state.get("selected_job")
        idx = ids.index(default) if default in ids else 0
        jid = st.selectbox("Completed job", ids, index=idx, format_func=lambda x: labels.get(x, x))
        st.session_state["selected_job"] = jid
        job = be.get_job(jid)
        st.markdown(f"### {be.TASKS.get(job['task'], {}).get('label', job['task'])} — `{job['id']}`")
        st.caption(f"Dataset `{job['dataset_id']}` | finished {short_time(job['finished_at'])} | duration {fmt_duration(job)} | output `{job['output_dir']}`")
        st.markdown("---")
        render_summary(job["task"], be.job_summary(job))

        st.markdown("---")
        st.markdown("##### Output artifacts in cloud storage")
        files = be.list_artifacts(job, max_size=5_000_000)
        if files:
            for f in files:
                rel = f["rel"]
                size = f["size"]
                if rel.count("/") <= 1:
                    cc = st.columns([3, 1, 1])
                    cc[0].write(f"`{rel}`")
                    cc[1].write(fmt_bytes(size))
                    try:
                        cc[2].download_button(
                            "Download",
                            data=be.read_artifact(job, rel),
                            file_name=Path(rel).name,
                            key=f"dl_{jid}_{rel}",
                            mime="application/octet-stream",
                        )
                    except Exception:
                        cc[2].write("-")
            with st.expander("More files under this job's output folder"):
                st.dataframe(
                    pd.DataFrame([{"path": f["rel"], "size": fmt_bytes(f["size"])} for f in files]),
                    use_container_width=True,
                    hide_index=True,
                )
        else:
            st.caption("No artifact files found in storage for this job.")

# auto-refresh loop while jobs are active
if auto_refresh:
    act = active_jobs()
    if act:
        time.sleep(2)
        st.rerun()
