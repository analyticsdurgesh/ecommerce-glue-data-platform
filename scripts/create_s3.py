"""Create the data lake bucket if it does not exist, then apply its security settings. Deletes nothing."""
from __future__ import annotations

import sys

from botocore.exceptions import ClientError

from aws_common import client, get_logger, load_config

log = get_logger("create_s3")


def bucket_state(bucket: str) -> str:
    try:
        client("s3").head_bucket(Bucket=bucket)
        return "mine"
    except ClientError as e:
        code = e.response["ResponseMetadata"]["HTTPStatusCode"]
        if code == 404:
            return "free"
        if code in (301, 403):
            return "taken"
        raise


def ensure_bucket() -> None:
    cfg, s3 = load_config(), client("s3")
    bucket, region = cfg["s3"]["bucket"], cfg["aws"]["region"]
    state = bucket_state(bucket)
    if state == "taken":
        raise RuntimeError(f"{bucket} belongs to another account or region. Choose another s3.bucket in the config.")
    if state == "free":
        where = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
        s3.create_bucket(Bucket=bucket, **where)
        s3.get_waiter("bucket_exists").wait(Bucket=bucket)
    log.info("bucket %s: %s", bucket, "created" if state == "free" else "already exists")
    s3.put_public_access_block(
        Bucket=bucket,
        PublicAccessBlockConfiguration=dict.fromkeys(
            ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"), True
        ),
    )
    s3.put_bucket_encryption(
        Bucket=bucket,
        ServerSideEncryptionConfiguration={
            "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
        },
    )
    # Only throwaway output expires: query results, temp files and unfinished uploads. Never raw data.
    expiring = [cfg["s3"]["athena_results_prefix"], "tmp"]
    rules = [
        {"ID": f"expire-{p}", "Status": "Enabled", "Filter": {"Prefix": f"{p}/"},
         "Expiration": {"Days": cfg["s3"]["athena_results_expiry_days"]}} for p in expiring
    ]
    rules.append({"ID": "abort-uploads", "Status": "Enabled", "Filter": {"Prefix": ""},
                  "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}})
    s3.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={"Rules": rules})
    log.info("public access blocked, SSE-S3 encryption on, lifecycle rules set")


def main() -> int:
    try:
        ensure_bucket()
        return 0
    except (ClientError, RuntimeError) as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
