"""DigitalOcean one-time setup: SSH key registration, Spaces key + bucket, config file.

Runs in WSL:  /home/l0ffytaro/sparkenv/bin/python scripts/do_setup.py
Writes /home/l0ffytaro/.do_config.json  (contains secrets, chmod 600).
"""
import json
import os
import secrets
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

TOKEN_FILE = Path("/home/l0ffytaro/.do_token")
CONFIG_FILE = Path("/home/l0ffytaro/.do_config.json")
SSH_PUB = Path("/home/l0ffytaro/.ssh/id_ed25519.pub")
REGION = "fra1"


def api(method, path, body=None, token=None):
    token = token or TOKEN_FILE.read_text().strip()
    url = "https://api.digitalocean.com/v2" + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", "Bearer " + token)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            txt = r.read().decode()
            return r.status, (json.loads(txt) if txt else {})
    except urllib.error.HTTPError as e:
        txt = e.read().decode()
        try:
            return e.code, json.loads(txt)
        except Exception:
            return e.code, {"raw": txt}


def main():
    cfg = json.loads(CONFIG_FILE.read_text()) if CONFIG_FILE.exists() else {}
    status, acct = api("GET", "/account")
    print("account:", status, acct.get("account", {}).get("email"), acct.get("account", {}).get("status"))

    # 1) SSH key
    pub = SSH_PUB.read_text().strip()
    status, keys = api("GET", "/account/keys")
    existing = [k for k in keys.get("ssh_keys", []) if k.get("public_key", "").strip() == pub]
    if existing:
        key = existing[0]
    else:
        status, resp = api("POST", "/account/keys", {"name": "spark-project-key", "public_key": pub})
        print("create ssh key:", status, resp.get("message", ""))
        key = resp.get("ssh_key", {})
    print("ssh key id:", key.get("id"), "fingerprint:", key.get("fingerprint"))
    cfg["ssh_key_id"] = key.get("id")
    cfg["ssh_key_fingerprint"] = key.get("fingerprint")
    cfg["ssh_private_key"] = "/home/l0ffytaro/.ssh/id_ed25519"

    # 2) Spaces key (S3 credentials)
    status, skeys = api("GET", "/spaces/keys")
    if status == 200 and skeys.get("keys"):
        k = skeys["keys"][0]
        # list endpoint never returns the secret; if we already stored it, reuse
        if cfg.get("s3_access_key") == k.get("access_key") and cfg.get("s3_secret_key"):
            print("reusing stored spaces key", cfg["s3_access_key"][:6] + "...")
        else:
            cfg["s3_access_key"] = k.get("access_key")
    if not cfg.get("s3_secret_key"):
        # delete old key with same name if exists, then create a new one and capture the secret
        for old in skeys.get("keys", []) if status == 200 else []:
            if old.get("name") == "spark-project-s3":
                api("DELETE", f"/spaces/keys/{old['access_key']}")
        status, resp = api("POST", "/spaces/keys", {
            "name": "spark-project-s3",
            "grants": [{"bucket": "", "permission": "fullaccess"}],
        })
        print("create spaces key:", status, {k: (v if k != "secret_key" else "***") for k, v in resp.items()} if status < 300 else resp)
        if status >= 300:
            status, resp = api("POST", "/spaces/keys", {
                "name": "spark-project-s3",
                "grants": [{"bucket": "*", "permission": "fullaccess"}],
            })
            print("retry create spaces key:", status, {k: (v if k != "secret_key" else "***") for k, v in resp.items()} if status < 300 else resp)
        key_resp = resp.get("key", resp) if isinstance(resp, dict) else {}
        cfg["s3_access_key"] = key_resp.get("access_key")
        cfg["s3_secret_key"] = key_resp.get("secret_key")
    print("spaces access_key:", cfg.get("s3_access_key"))

    # 3) Spaces bucket
    bucket = cfg.get("bucket") or f"spark-cloud-{secrets.token_hex(4)}"
    import boto3
    from botocore.exceptions import ClientError

    s3 = boto3.client(
        "s3",
        endpoint_url=f"https://{REGION}.digitaloceanspaces.com",
        region_name=REGION,
        aws_access_key_id=cfg["s3_access_key"],
        aws_secret_access_key=cfg["s3_secret_key"],
    )
    try:
        s3.head_bucket(Bucket=bucket)
        print("bucket exists:", bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
        print("bucket created:", bucket)
    cfg.update({"bucket": bucket, "region": REGION, "endpoint": f"https://{REGION}.digitaloceanspaces.com"})
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2))
    os.chmod(CONFIG_FILE, 0o600)
    print("config saved:", CONFIG_FILE)


if __name__ == "__main__":
    main()
