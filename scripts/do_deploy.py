"""DigitalOcean provisioning / deployment helper (run inside WSL).

Examples:
  python scripts/do_deploy.py sizes
  python scripts/do_deploy.py create --name spark-master --role master
  python scripts/do_deploy.py create --name spark-worker-1 --role worker --master-ip 10.0.0.5
  python scripts/do_deploy.py list
  python scripts/do_deploy.py wait --ip <public-ip> [--ready]
  python scripts/do_deploy.py deploy-app --ip <master-public-ip> --master-private-ip <private-ip>
  python scripts/do_deploy.py ssh --ip <ip> --cmd 'hostname -I'
  python scripts/do_deploy.py destroy --name spark-worker-3
"""
import argparse
import base64
import io
import json
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

CONFIG_FILE = Path("/home/l0ffytaro/.do_config.json")
PROJECT = Path("/mnt/c/Users/newkk/OneDrive/Documents/uni-4th-1/Cloud and Distributed Systems (SICT 4313)/cloud-spark-analytics")
SSH_KEY = "/home/l0ffytaro/.ssh/id_ed25519"
SSH_OPTS = ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "ConnectTimeout=10", "-o", "LogLevel=ERROR"]


def load_cfg():
    return json.loads(CONFIG_FILE.read_text())


def save_cfg(cfg):
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2))


def api(cfg, method, path, body=None, timeout=60):
    url = "https://api.digitalocean.com/v2" + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", "Bearer " + cfg["token"] if "token" in cfg else "Bearer " + Path("/home/l0ffytaro/.do_token").read_text().strip())
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            txt = r.read().decode()
            return r.status, (json.loads(txt) if txt else {})
    except urllib.error.HTTPError as e:
        txt = e.read().decode()
        try:
            return e.code, json.loads(txt)
        except Exception:
            return e.code, {"raw": txt}


def ssh(ip, cmd, check=True, timeout=120, input_bytes=None):
    p = subprocess.run(["ssh"] + SSH_OPTS + [f"-i", SSH_KEY, f"root@{ip}", cmd],
                       input=input_bytes, capture_output=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"ssh failed ({p.returncode}): {p.stderr.decode(errors='replace')[-500:]}")
    return p


def list_droplets(cfg):
    status, resp = api(cfg, "GET", "/droplets?per_page=200")
    return resp.get("droplets", [])


def find_droplet(cfg, name):
    for d in list_droplets(cfg):
        if d["name"] == name:
            return d
    return None


def ips_of(droplet):
    pub, priv = None, None
    for n in droplet.get("networks", {}).get("v4", []):
        if n.get("type") == "public":
            pub = n.get("ip_address")
        elif n.get("type") == "private":
            priv = n.get("ip_address")
    return pub, priv


def cloud_init(cfg, role, master_ip):
    tpl = (PROJECT / "deploy" / "spark_bootstrap.sh").read_text()
    script = (tpl.replace("__ROLE__", role)
                 .replace("__MASTER_IP__", master_ip or "")
                 .replace("__S3_KEY__", cfg["s3_access_key"])
                 .replace("__S3_SECRET__", cfg["s3_secret_key"])
                 .replace("__S3_ENDPOINT__", cfg["endpoint"]))
    b64 = base64.b64encode(script.encode()).decode()
    return (
        "#cloud-config\n"
        "write_files:\n"
        "  - path: /usr/local/bin/spark-bootstrap.sh\n"
        "    permissions: '0755'\n"
        "    encoding: b64\n"
        f"    content: {b64}\n"
        "runcmd:\n"
        "  - bash /usr/local/bin/spark-bootstrap.sh > /var/log/spark-bootstrap.log 2>&1\n"
        "  - touch /opt/bootstrap_done\n"
    )


def create_droplet(cfg, name, role, master_ip, size, image="ubuntu-24-04-x64"):
    existing = find_droplet(cfg, name)
    if existing:
        pub, priv = ips_of(existing)
        print(f"droplet {name} already exists: public={pub} private={priv} status={existing.get('status')}")
        return existing
    body = {
        "name": name,
        "region": cfg["region"],
        "size": size,
        "image": image,
        "ssh_keys": [cfg["ssh_key_fingerprint"]],
        "backups": False,
        "ipv6": False,
        "monitoring": False,
        "tags": ["spark"],
        "user_data": cloud_init(cfg, role, master_ip),
    }
    status, resp = api(cfg, "POST", "/droplets", body)
    if status >= 300:
        raise RuntimeError(f"create droplet failed: {status} {resp}")
    d = resp["droplet"]
    did = d["id"]
    # wait until active
    for _ in range(60):
        time.sleep(3)
        _, r = api(cfg, "GET", f"/droplets/{did}")
        d = r.get("droplet", d)
        if d.get("status") == "active":
            break
    pub, priv = ips_of(d)
    print(f"created {name}: id={did} public={pub} private={priv} status={d.get('status')}")
    return d


def wait_ready(ip, what="ssh", timeout=900, ready_file=None):
    t0 = time.time()
    last = ""
    while time.time() - t0 < timeout:
        try:
            p = ssh(ip, "echo OK", check=False, timeout=20)
            if p.returncode == 0 and p.stdout.decode().strip() == "OK":
                if ready_file:
                    p2 = ssh(ip, f"test -f {ready_file} && echo READY || echo WAIT", check=False, timeout=20)
                    if b"READY" in p2.stdout:
                        print(f"{what}: ready in {time.time() - t0:.0f}s")
                        return True
                    last = "ssh ok, bootstrap still running"
                else:
                    print(f"{what}: ssh ready in {time.time() - t0:.0f}s")
                    return True
        except Exception as e:
            last = str(e)[:120]
        time.sleep(5)
    print(f"{what}: timeout waiting ({last})")
    return False


def tar_bytes(paths):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for rel in paths:
            src = PROJECT / rel
            if src.is_dir():
                for p in sorted(src.rglob("*")):
                    if p.is_file() and "__pycache__" not in p.parts and not p.name.endswith(".pyc"):
                        tf.add(p, arcname=str(Path(rel) / p.relative_to(src)))
            elif src.exists():
                tf.add(src, arcname=rel)
    return buf.getvalue()


def deploy_app(cfg, master_pub, master_priv, size="s-2vcpu-4gb"):
    print("waiting for master bootstrap...")
    if not wait_ready(master_pub, "master", timeout=900, ready_file="/opt/spark/READY"):
        raise SystemExit("master not ready")
    # upload project files
    data = tar_bytes(["app", "spark_jobs", "requirements.txt", "scripts/seed_dataset.py", "scripts/bench_runner.py"])
    ssh(master_pub, "mkdir -p /opt/sparkapp/data /opt/sparkapp/.streamlit && tar -xzf - -C /opt/sparkapp", input_bytes=data, timeout=180)
    # config files
    env = "\n".join([
        "APP_DATA_DIR=/opt/sparkapp/data",
        "STORAGE_BACKEND=s3",
        "RUNNER_BACKEND=spark",
        f"S3_ENDPOINT={cfg['endpoint']}",
        f"S3_REGION={cfg['region']}",
        f"S3_BUCKET={cfg['bucket']}",
        f"S3_ACCESS_KEY={cfg['s3_access_key']}",
        f"S3_SECRET_KEY={cfg['s3_secret_key']}",
        "SPARK_HOME=/opt/spark",
        f"SPARK_MASTER_URL=spark://{master_priv}:7077",
        "SPARK_SUBMIT=/opt/spark/bin/spark-submit",
        "",
    ])
    ssh(master_pub, "cat > /opt/sparkapp/.env <<'EOF'\n" + env + "EOF\nchmod 600 /opt/sparkapp/.env")
    streamlit_cfg = "[server]\nmaxUploadSize = 300\nheadless = true\n\n[browser]\ngatherUsageStats = false\n"
    ssh(master_pub, "cat > /opt/sparkapp/.streamlit/config.toml <<'EOF'\n" + streamlit_cfg + "EOF")
    # systemd unit
    unit = """[Unit]
Description=Cloud Spark Analytics (Streamlit UI + job service)
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/sparkapp
EnvironmentFile=/opt/sparkapp/.env
ExecStart=/opt/sparkapp/venv/bin/streamlit run /opt/sparkapp/app/streamlit_app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
"""
    ssh(master_pub, "cat > /etc/systemd/system/sparkapp.service <<'EOF'\n" + unit + "EOF")
    # venv + deps
    print("installing app dependencies on master (this can take 1-3 minutes)...")
    cmd = ("set -e; if [ ! -x /opt/sparkapp/venv/bin/python ]; then python3 -m venv /opt/sparkapp/venv; fi; "
           "/opt/sparkapp/venv/bin/pip install -q --disable-pip-version-check streamlit pandas boto3; "
           "systemctl daemon-reload; systemctl enable sparkapp >/dev/null 2>&1 || true; systemctl restart sparkapp; sleep 4; "
           "systemctl is-active sparkapp; curl -s -m 5 http://localhost:8501/_stcore/health || true")
    p = ssh(master_pub, cmd, timeout=900)
    out = p.stdout.decode(errors="replace")
    print("deploy output tail:", out[-300:])
    # save info
    cfg["master_public_ip"] = master_pub
    cfg["master_private_ip"] = master_priv
    cfg.setdefault("droplets", {})["spark-master"] = {"public": master_pub, "private": master_priv, "role": "master"}
    save_cfg(cfg)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("sizes")
    p = sub.add_parser("create")
    p.add_argument("--name", required=True)
    p.add_argument("--role", choices=["master", "worker"], required=True)
    p.add_argument("--master-ip", default="")
    p.add_argument("--size", default="s-2vcpu-4gb")
    p.add_argument("--image", default="ubuntu-24-04-x64")
    p = sub.add_parser("create-workers")
    p.add_argument("--count", type=int, default=8)
    p.add_argument("--master-ip", required=True)
    p.add_argument("--size", default="s-2vcpu-4gb")
    p.add_argument("--image", default="ubuntu-24-04-x64")
    p = sub.add_parser("wait-workers")
    p.add_argument("--count", type=int, default=8)
    sub.add_parser("list")
    p = sub.add_parser("wait")
    p.add_argument("--ip", required=True)
    p.add_argument("--ready", action="store_true")
    p = sub.add_parser("deploy-app")
    p.add_argument("--ip", required=True)
    p.add_argument("--master-private-ip", required=True)
    p = sub.add_parser("ssh")
    p.add_argument("--ip", required=True)
    p.add_argument("--cmd", required=True)
    p = sub.add_parser("destroy")
    p.add_argument("--name", required=True)
    args = ap.parse_args()
    cfg = load_cfg()

    if args.cmd == "sizes":
        status, resp = api(cfg, "GET", "/sizes?per_page=200")
        for s in resp.get("sizes", []):
            if "fra1" in (s.get("regions") or []) and s.get("memory", 0) in (2048, 4096) and s.get("vcpus", 0) >= 1:
                print(s.get("slug"), "|", s.get("description"), "| $", s.get("price_hourly"), "/hr |", s.get("disk"), "GB disk", "| available:", s.get("available"))
    elif args.cmd == "create":
        create_droplet(cfg, args.name, args.role, args.master_ip, args.size, args.image)
    elif args.cmd == "create-workers":
        ids = {}
        for i in range(1, args.count + 1):
            name = f"spark-worker-{i}"
            existing = find_droplet(cfg, name)
            if existing:
                pub, priv = ips_of(existing)
                print(f"{name} exists public={pub} private={priv}")
                continue
            body = {
                "name": name, "region": cfg["region"], "size": args.size, "image": args.image,
                "ssh_keys": [cfg["ssh_key_fingerprint"]], "backups": False, "ipv6": False,
                "monitoring": False, "tags": ["spark"],
                "user_data": cloud_init(cfg, "worker", args.master_ip),
            }
            status, resp = api(cfg, "POST", "/droplets", body)
            if status >= 300:
                print("ERR", name, status, resp)
                continue
            ids[name] = resp["droplet"]["id"]
            print("requested", name, resp["droplet"]["id"], flush=True)
        # wait until active in parallel
        if ids:
            deadline = time.time() + 300
            pending = dict(ids)
            while pending and time.time() < deadline:
                time.sleep(4)
                for name in list(pending):
                    _, r = api(cfg, "GET", f"/droplets/{pending[name]}")
                    d = r.get("droplet", {})
                    if d.get("status") == "active":
                        pub, priv = ips_of(d)
                        print(f"{name}: active public={pub} private={priv}", flush=True)
                        pending.pop(name)
    elif args.cmd == "wait-workers":
        ok = True
        for i in range(1, args.count + 1):
            name = f"spark-worker-{i}"
            d = find_droplet(cfg, name)
            if not d:
                print("missing droplet:", name)
                ok = False
                continue
            pub, priv = ips_of(d)
            r = wait_ready(pub, name, timeout=600, ready_file="/opt/spark/READY")
            ok = ok and r
        print("ALL_WORKERS_READY" if ok else "SOME_WORKERS_NOT_READY")
    elif args.cmd == "list":
        for d in list_droplets(cfg):
            pub, priv = ips_of(d)
            print(d["name"], d.get("status"), d.get("size_slug"), "public:", pub, "private:", priv)
    elif args.cmd == "wait":
        wait_ready(args.ip, args.ip, timeout=900, ready_file="/opt/spark/READY" if args.ready else None)
    elif args.cmd == "deploy-app":
        deploy_app(cfg, args.ip, args.master_private_ip)
    elif args.cmd == "ssh":
        p = ssh(args.ip, args.cmd, timeout=900)
        print(p.stdout.decode(errors="replace"))
    elif args.cmd == "destroy":
        d = find_droplet(cfg, args.name)
        if not d:
            print("not found:", args.name)
            return
        status, resp = api(cfg, "DELETE", f"/droplets/{d['id']}")
        print("destroy", args.name, d["id"], status)
        cfg.get("droplets", {}).pop(args.name, None)
        save_cfg(cfg)


if __name__ == "__main__":
    main()
