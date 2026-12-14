"""Upload raw CSVs to s3://<bucket>/raw/, keeping file names and ingestion_date folders.

Safe to re-run: a file already in S3 with the same size and MD5 is skipped. Uploads go oldest
ingestion_date first. Every run writes a manifest to logs/. Local files are never changed.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError

from aws_common import ROOT, client, get_logger, load_config

log = get_logger("upload_data")


def day_of(path: Path) -> str:
    if not path.parent.name.startswith("ingestion_date="):
        raise ValueError(f"{path} is not inside an ingestion_date=YYYY-MM-DD folder")
    return path.parent.name.split("=", 1)[1]


def remote_objects(bucket: str) -> dict[str, tuple[int, str]]:
    pages = client("s3").get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="raw/")
    return {o["Key"]: (o["Size"], o["ETag"].strip('"')) for page in pages for o in page.get("Contents", [])}


def fingerprint(path: Path) -> tuple[int, str]:
    # With SSE-S3 and a single-part upload (all files here are under 8 MB) the ETag is the MD5.
    data = path.read_bytes()
    return len(data), hashlib.md5(data, usedforsecurity=False).hexdigest()


def upload(source: Path, upto: str = "") -> list[dict]:
    cfg, s3 = load_config(), client("s3")
    bucket = cfg["s3"]["bucket"]
    files = sorted(source.glob("*/ingestion_date=*/*.csv"), key=lambda p: (day_of(p), p.name))
    files = [f for f in files if not upto or day_of(f) <= upto]
    if not files:
        raise FileNotFoundError(f"No CSV files under {source}")
    local = {f"raw/{f.relative_to(source).as_posix()}": (f, *fingerprint(f)) for f in files}
    remote = remote_objects(bucket)
    todo = [k for k, (_, size, md5) in local.items() if remote.get(k) != (size, md5)]
    skipped = len(local) - len(todo)
    log.info("%d local files, %d already in S3, %d to upload", len(local), skipped, len(todo))

    def put(key: str) -> str | None:
        try:
            s3.upload_file(str(local[key][0]), bucket, key, ExtraArgs={"ContentType": "text/csv"})
            log.info("uploaded %s (%d bytes)", key, local[key][1])
            return None
        except (S3UploadFailedError, BotoCoreError, ClientError) as e:
            log.warning("failed %s: %s", key, e)
            return key

    pending = todo
    for attempt in range(1, cfg["ingestion"]["max_retry_rounds"] + 1):
        with ThreadPoolExecutor(cfg["ingestion"]["threads"]) as pool:
            pending = [k for k in pool.map(put, pending) if k]
        if not pending:
            break
        log.warning("round %d: %d files failed, retrying", attempt, len(pending))
        time.sleep(2**attempt)

    remote = remote_objects(bucket)  # verify against what S3 actually holds
    rows = [
        {"key": k, "size_bytes": size, "md5": md5,
         "action": "uploaded" if k in set(todo) else "skipped", "verified": remote.get(k) == (size, md5)}
        for k, (_, size, md5) in local.items()
    ]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    manifest = ROOT / "logs" / f"upload_manifest_{stamp}.csv"
    with manifest.open("w", newline="") as f:
        w = csv.DictWriter(f, rows[0].keys())
        w.writeheader()
        w.writerows(rows)
    bad = [r["key"] for r in rows if not r["verified"]]
    log.info("%d files, %.1f MB, manifest %s", len(rows), sum(r["size_bytes"] for r in rows) / 1e6, manifest.name)
    if bad:
        raise RuntimeError(f"{len(bad)} files failed verification, first: {bad[0]}. Run the command again.")
    log.info("all files verified by size and MD5")
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", default=load_config()["ingestion"]["source_dir"])
    ap.add_argument("--upto", default="", help="only folders up to this ingestion_date")
    args = ap.parse_args()
    try:
        upload((ROOT / args.source).resolve(), args.upto)
        return 0
    except (ClientError, RuntimeError, FileNotFoundError, ValueError) as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
