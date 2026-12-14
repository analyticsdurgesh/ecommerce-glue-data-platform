"""Start the Glue workflow, or one job, and follow it to the end. Exits non-zero if anything fails."""
from __future__ import annotations

import argparse
import sys
import time

from botocore.exceptions import ClientError

from aws_common import client, get_logger, load_config

log = get_logger("run_workflow")
DONE = {"SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED", "ERROR"}


def follow_job(name: str, run_id: str) -> dict:
    state = ""
    while True:
        run = client("glue").get_job_run(JobName=name, RunId=run_id)["JobRun"]
        if run["JobRunState"] != state:
            state = run["JobRunState"]
            log.info("%s %s", name, state)
        if state in DONE:
            break
        time.sleep(10)
    dpu_hours = run.get("MaxCapacity", 0) * run.get("ExecutionTime", 0) / 3600
    log.info("%s finished in %ss, about %.2f DPU-hours", name, run.get("ExecutionTime"), dpu_hours)
    if state != "SUCCEEDED":
        raise RuntimeError(f"{name} {state}: {run.get('ErrorMessage', 'no message')}")
    return run


def run_job(kind: str, args: dict) -> dict:
    name = load_config()["glue"]["jobs"][kind]["name"]
    run_id = client("glue").start_job_run(JobName=name, Arguments=args)["JobRunId"]
    log.info("started %s %s", name, run_id)
    return follow_job(name, run_id)


def run_workflow() -> None:
    glue, name = client("glue"), load_config()["glue"]["workflow"]
    run_id = glue.start_workflow_run(Name=name)["RunId"]
    log.info("started workflow %s %s", name, run_id)
    seen: dict[str, str] = {}
    while True:
        run = glue.get_workflow_run(Name=name, RunId=run_id, IncludeGraph=True)["Run"]
        for node in run["Graph"]["Nodes"]:
            for jr in node.get("JobDetails", {}).get("JobRuns", []):
                if seen.get(jr["Id"]) != jr["JobRunState"]:
                    seen[jr["Id"]] = jr["JobRunState"]
                    log.info("%s %s %s", jr["JobName"], jr["JobRunState"], jr.get("ErrorMessage", ""))
        if run["Status"] in ("COMPLETED", "STOPPED", "ERROR"):
            break
        time.sleep(15)
    stats = run["Statistics"]
    log.info("workflow %s %s", run["Status"], stats)
    if run["Status"] != "COMPLETED" or stats["SucceededActions"] < 2:
        raise RuntimeError("The workflow did not complete both jobs. See the messages above.")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--job", choices=["silver", "gold"], help="run one job instead of the workflow")
    ap.add_argument("--upto", default="", help="with --job silver: only ingestion dates up to this day")
    ap.add_argument("--reprocess", action="store_true", help="with --job silver: ignore the file ledger")
    a = ap.parse_args()
    try:
        if a.job:
            extra = {}
            if a.upto:
                extra["--INGEST_UPTO"] = a.upto
            if a.reprocess:
                extra["--REPROCESS"] = "true"
            run_job(a.job, extra)
        else:
            run_workflow()
        return 0
    except (ClientError, RuntimeError) as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
