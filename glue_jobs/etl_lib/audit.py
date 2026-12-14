"""Run-level audit trail, written for successes and failures alike."""
from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timezone

from etl_lib.runtime import JobContext, get_logger
from etl_lib.schemas import TABLES

log = get_logger("audit")


@contextmanager
def audited_run(ctx: JobContext):
    """Yields a dict for the job to fill in. Records SUCCEEDED or FAILED, then re-raises any error so
    Glue marks the run failed, the workflow stops before Gold, and the alert fires."""
    started, details = datetime.now(timezone.utc), {}
    try:
        yield details
    except Exception as exc:
        try:
            _write(ctx, "FAILED", started, details, f"{type(exc).__name__}: {exc}"[:2000])
        except Exception:  # the original error matters more than a failed audit write
            log.exception("Could not write the FAILED audit row")
        raise
    _write(ctx, "SUCCEEDED", started, details, None)


def _write(ctx: JobContext, status: str, started: datetime, details: dict, error: str | None) -> None:
    ended = datetime.now(timezone.utc)
    row = (
        ctx.run_id, ctx.job_name, status, started, ended, (ended - started).total_seconds(),
        json.dumps(details, default=str), error,
    )
    table = "audit_pipeline_runs"
    ctx.spark.createDataFrame([row], TABLES[table][0]).writeTo(ctx.table(table)).append()
    log.info("run %s %s %s", ctx.run_id, status, json.dumps(details, default=str))
