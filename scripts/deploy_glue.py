"""Upload job code and create or update the database, jobs, workflow, triggers and Athena workgroup."""
from __future__ import annotations

import sys

from botocore.exceptions import ClientError

from aws_common import ROOT, client, get_logger, load_config
from package import build_zip

log = get_logger("deploy_glue")


def exists(call, **kwargs) -> bool:
    try:
        call(**kwargs)
        return True
    except client("glue").exceptions.EntityNotFoundException:
        return False


def deploy() -> None:
    cfg = load_config()
    glue, s3, bucket = client("glue"), client("s3"), cfg["s3"]["bucket"]
    base, tags = f"s3://{bucket}", {"project": cfg["project"]}
    role = client("iam").get_role(RoleName=cfg["glue"]["role_name"])["Role"]["Arn"]  # fails clearly if absent

    prefix = cfg["s3"]["artifacts_prefix"]
    s3.upload_file(str(build_zip()), bucket, f"{prefix}/etl_lib.zip")
    for job in cfg["glue"]["jobs"].values():
        s3.upload_file(str(ROOT / "glue_jobs" / job["script"]), bucket, f"{prefix}/{job['script']}")
    log.info("job code uploaded to %s/%s/", base, prefix)

    db = cfg["glue"]["database"]
    if not exists(glue.get_database, Name=db):
        glue.create_database(DatabaseInput={"Name": db, "Description": "E-commerce lakehouse"})
    log.info("database %s ready", db)

    for kind, job in cfg["glue"]["jobs"].items():
        args = {
            "--extra-py-files": f"{base}/{prefix}/etl_lib.zip",
            "--datalake-formats": "iceberg",
            "--LAKE_ROOT": base,
            "--DATABASE": db,
            "--TempDir": f"{base}/tmp/",
            "--enable-metrics": "true",
            "--enable-observability-metrics": "true",
            "--enable-continuous-cloudwatch-log": "true",
            "--job-bookmark-option": "job-bookmark-disable",  # the file ledger tracks progress instead
        }
        if kind == "silver":
            args["--RAW_ROOT"] = f"{base}/raw"
        spec = {
            "Role": role,
            "Command": {"Name": "glueetl", "PythonVersion": "3",
                        "ScriptLocation": f"{base}/{prefix}/{job['script']}"},
            "DefaultArguments": args,
            "GlueVersion": cfg["glue"]["version"],
            "WorkerType": job["worker_type"],
            "NumberOfWorkers": job["workers"],
            "Timeout": job["timeout_minutes"],
            "MaxRetries": job["max_retries"],
            "ExecutionProperty": {"MaxConcurrentRuns": 1},  # two writers would race on the file ledger
        }
        if exists(glue.get_job, JobName=job["name"]):
            glue.update_job(JobName=job["name"], JobUpdate=spec)
        else:
            glue.create_job(Name=job["name"], Tags=tags, **spec)
        log.info("job %s ready", job["name"])

    wf, jobs = cfg["glue"]["workflow"], cfg["glue"]["jobs"]
    if not exists(glue.get_workflow, Name=wf):
        glue.create_workflow(Name=wf, Description="Bronze to Silver, then Gold", MaxConcurrentRuns=1, Tags=tags)
    if not exists(glue.get_trigger, Name="ecommerce-start"):
        glue.create_trigger(Name="ecommerce-start", WorkflowName=wf, Type="ON_DEMAND",
                            Actions=[{"JobName": jobs["silver"]["name"]}], Tags=tags)
    if not exists(glue.get_trigger, Name="ecommerce-gold-after-silver"):
        glue.create_trigger(
            Name="ecommerce-gold-after-silver", WorkflowName=wf, Type="CONDITIONAL", StartOnCreation=True,
            Predicate={"Conditions": [{"LogicalOperator": "EQUALS", "JobName": jobs["silver"]["name"],
                                       "State": "SUCCEEDED"}]},
            Actions=[{"JobName": jobs["gold"]["name"]}], Tags=tags)
    log.info("workflow %s ready: Gold starts only after Silver succeeds", wf)

    athena, group = client("athena"), cfg["athena"]["workgroup"]
    settings = {
        "ResultConfiguration": {"OutputLocation": f"{base}/{cfg['s3']['athena_results_prefix']}/"},
        "EnforceWorkGroupConfiguration": True,
        "PublishCloudWatchMetricsEnabled": True,
        "BytesScannedCutoffPerQuery": cfg["athena"]["max_scan_mb_per_query"] * 1024 * 1024,
    }
    try:
        athena.create_work_group(Name=group, Configuration=settings)
    except athena.exceptions.InvalidRequestException as e:
        if "already" not in str(e).lower():
            raise
        athena.update_work_group(WorkGroup=group, ConfigurationUpdates={
            "ResultConfigurationUpdates": settings["ResultConfiguration"],
            **{k: v for k, v in settings.items() if k != "ResultConfiguration"}})
    log.info("athena workgroup %s ready", group)


def main() -> int:
    try:
        deploy()
        return 0
    except ClientError as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
