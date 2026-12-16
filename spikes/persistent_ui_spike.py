"""Throwaway spike: can raw Spark event logs be downloaded through the EMR persistent app UI?

Uses the default boto3 credential chain (exported temporary credentials). Never prints the
presigned URL or any credential: only status codes, content types and sizes.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import requests

OUT = Path("/tmp/spike")


def log(*a):
    print(*a, flush=True)


def probe(sess: requests.Session, base: str, paths: list[str]) -> dict[str, requests.Response]:
    out = {}
    for p in paths:
        t = time.time()
        try:
            r = sess.get(base + p, timeout=120, allow_redirects=True)
        except requests.RequestException as e:
            log(f"  GET {p}: {type(e).__name__}")
            continue
        log(f"  GET {p}: {r.status_code} {r.headers.get('content-type', '')} "
            f"{len(r.content)} B in {time.time() - t:.1f}s")
        out[p] = r
    return out


def provisioned(emr, cluster_id: str) -> None:
    t0 = time.time()
    arn = emr.describe_cluster(ClusterId=cluster_id)["Cluster"]["ClusterArn"]
    ui_id = emr.create_persistent_app_ui(TargetResourceArn=arn)["PersistentAppUIId"]
    log(f"created persistent UI ({time.time() - t0:.1f}s)")
    for _ in range(60):
        st = emr.describe_persistent_app_ui(PersistentAppUIId=ui_id)["PersistentAppUI"]
        status = st.get("PersistentAppUIStatus")
        if status == "ATTACHED":
            break
        time.sleep(2)
    log(f"status {status} after {time.time() - t0:.1f}s")
    url = emr.get_persistent_app_ui_presigned_url(
        PersistentAppUIId=ui_id, PersistentAppUIType="SHS")["PresignedURL"]
    parts = urlsplit(url)
    base = f"{parts.scheme}://{parts.netloc}"
    log(f"presigned host path prefix: {parts.path.split('?')[0][:40]}")
    s = requests.Session()
    r = s.get(url, timeout=60, allow_redirects=True)
    log(f"  presigned GET: {r.status_code}, cookies={sorted(s.cookies.keys())}, final path={urlsplit(r.url).path}")
    res = probe(s, base, ["/shs/api/v1/applications", "/api/v1/applications"])
    apps = None
    for p, resp in res.items():
        if resp.ok and "json" in resp.headers.get("content-type", ""):
            apps, prefix = resp.json(), p.rsplit("/applications", 1)[0]
            break
    if not apps:
        log("no application list reachable")
        return
    log(f"applications: {[a.get('id') for a in apps][:5]}")
    app_id = apps[0]["id"]
    got = probe(s, base, [f"{prefix}/applications/{app_id}/logs"])
    for resp in got.values():
        if resp.ok:
            OUT.mkdir(exist_ok=True)
            dest = OUT / f"{app_id}.zip"
            dest.write_bytes(resp.content)
            log(f"saved {dest} ({dest.stat().st_size} B), total {time.time() - t0:.1f}s")


def serverless(sls, app_id: str, run_id: str) -> None:
    t0 = time.time()
    url = sls.get_dashboard_for_job_run(applicationId=app_id, jobRunId=run_id)["url"]
    parts = urlsplit(url)
    base = f"{parts.scheme}://{parts.netloc}"
    s = requests.Session()
    r = s.get(url, timeout=60, allow_redirects=True)
    log(f"  dashboard GET: {r.status_code}, cookies={sorted(s.cookies.keys())}, final path={urlsplit(r.url).path}")
    res = probe(s, base, ["/shs/api/v1/applications", "/api/v1/applications"])
    for p, resp in res.items():
        if resp.ok and "json" in resp.headers.get("content-type", ""):
            apps = resp.json()
            log(f"applications: {[a.get('id') for a in apps][:5]}")
            prefix = p.rsplit("/applications", 1)[0]
            got = probe(s, base, [f"{prefix}/applications/{apps[0]['id']}/logs"])
            for g in got.values():
                if g.ok:
                    OUT.mkdir(exist_ok=True)
                    dest = OUT / f"sls-{run_id}.zip"
                    dest.write_bytes(g.content)
                    log(f"saved {dest} ({dest.stat().st_size} B), total {time.time() - t0:.1f}s")
            return
    log("no application list reachable")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="eu-central-1")
    ap.add_argument("--cluster-id")
    ap.add_argument("--serverless", nargs=2, metavar=("APP_ID", "RUN_ID"))
    a = ap.parse_args()
    session = boto3.Session(region_name=a.region)
    if a.cluster_id:
        log(f"== provisioned {a.cluster_id}")
        provisioned(session.client("emr"), a.cluster_id)
    if a.serverless:
        log(f"== serverless {a.serverless[0]}/{a.serverless[1]}")
        serverless(session.client("emr-serverless"), *a.serverless)
    return 0


if __name__ == "__main__":
    sys.exit(main())
