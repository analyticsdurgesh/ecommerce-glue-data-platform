"""Set up and run the whole project in your own AWS account with one command.

    python run_all.py              asks before it creates anything
    python run_all.py --yes        does not ask
    python run_all.py --skip-permissions     the IAM stack already exists

Works the same on Windows, Mac and AWS CloudShell. Safe to run again: finished steps are skipped.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "scripts"))

from botocore.exceptions import BotoCoreError, ClientError  # noqa: E402

import athena_query  # noqa: E402
import create_s3  # noqa: E402
import deploy_glue  # noqa: E402
import run_workflow  # noqa: E402
import upload_data  # noqa: E402
import validate  # noqa: E402
from aws_common import client, get_logger, load_config  # noqa: E402

STACK = "ecommerce-etl-bootstrap"
log = get_logger("run_all")


def ensure_permissions(account: str) -> None:
    """Create the IAM roles, alert topic and (disabled) schedule from infrastructure/bootstrap.yaml."""
    cfn, cfg = client("cloudformation"), load_config()
    try:
        status = cfn.describe_stacks(StackName=STACK)["Stacks"][0]["StackStatus"]
    except ClientError as e:
        if "does not exist" not in str(e):
            raise
        status = ""
    if status in ("CREATE_COMPLETE", "UPDATE_COMPLETE", "UPDATE_ROLLBACK_COMPLETE"):
        log.info("permissions already set up")
        return
    if status and status != "CREATE_IN_PROGRESS":
        raise RuntimeError(f"Stack {STACK} is {status}. Delete it in the CloudFormation console, then run this again.")
    if not status:
        values = {
            "BucketName": cfg["s3"]["bucket"], "DatabaseName": cfg["glue"]["database"],
            "WorkflowName": cfg["glue"]["workflow"], "WorkgroupName": cfg["athena"]["workgroup"],
            "GlueRoleName": cfg["glue"]["role_name"], "DeveloperPrincipalArn": f"arn:aws:iam::{account}:root",
        }
        cfn.create_stack(
            StackName=STACK, Capabilities=["CAPABILITY_NAMED_IAM"],
            TemplateBody=(ROOT / "infrastructure" / "bootstrap.yaml").read_text("utf-8"),
            Parameters=[{"ParameterKey": k, "ParameterValue": v} for k, v in values.items()],
        )
    log.info("creating permissions, about 1 to 2 minutes")
    cfn.get_waiter("stack_create_complete").wait(StackName=STACK)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--yes", action="store_true")
    ap.add_argument("--skip-permissions", action="store_true")
    args = ap.parse_args()
    try:
        who, cfg = client("sts").get_caller_identity(), load_config()
        print(f"\nAccount : {who['Account']}\nIdentity: {who['Arn']}\nRegion  : {cfg['aws']['region']}"
              f"\nBucket  : {cfg['s3']['bucket']}\nData    : {cfg['ingestion']['source_dir']}")
        print("\nThis creates IAM roles, an S3 bucket, two Glue jobs, a workflow and an Athena workgroup, then runs"
              "\nthe jobs. Glue bills per run, and the stored files cost a little every month until you delete them.")
        if not args.yes and input("\nType yes to continue: ").strip().lower() != "yes":
            print("Nothing was created.")
            return 1
        if not args.skip_permissions:
            ensure_permissions(who["Account"])
        create_s3.ensure_bucket()
        deploy_glue.deploy()
        upload_data.upload((ROOT / cfg["ingestion"]["source_dir"]).resolve())
        run_workflow.run_workflow()
        sys.argv = [sys.argv[0]]
        if validate.main() or athena_query.main():
            return 1
        print("\nDone. Every total in Athena matches the source files.")
        return 0
    except (ClientError, BotoCoreError, RuntimeError, OSError) as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
