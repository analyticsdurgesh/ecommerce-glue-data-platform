"""Run the SQL files in sql/athena through Athena and print the results.

  python scripts/athena_query.py                     run every file
  python scripts/athena_query.py 02 05               run only the files with these prefixes
"""
from __future__ import annotations

import sys
import time

from botocore.exceptions import ClientError

from aws_common import ROOT, client, get_logger, load_config

log = get_logger("athena_query")


def run_sql(sql: str) -> tuple[list[str], list[list[str]]]:
    cfg, athena = load_config(), client("athena")
    qid = athena.start_query_execution(
        QueryString=sql, WorkGroup=cfg["athena"]["workgroup"],
        QueryExecutionContext={"Database": cfg["glue"]["database"]},
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query {qid} {status['State']}: {status.get('StateChangeReason')}")
    rows = [
        [c.get("VarCharValue", "") for c in r["Data"]]
        for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid)
        for r in page["ResultSet"]["Rows"]
    ]
    return rows[0], rows[1:]


def show(header: list[str], rows: list[list[str]]) -> None:
    cells = [[c[:48] for c in r] for r in [header, *rows]]
    widths = [max(len(r[i]) for r in cells) for i in range(len(header))]
    for n, r in enumerate(cells):
        print("  ".join(c.ljust(w) for c, w in zip(r, widths)))
        if n == 0:
            print("  ".join("-" * w for w in widths))


def main() -> int:
    wanted = tuple(sys.argv[1:])
    try:
        for path in sorted((ROOT / "sql" / "athena").glob("*.sql")):
            if wanted and not path.name.startswith(wanted):
                continue
            print(f"\n== {path.name}")
            show(*run_sql(path.read_text("utf-8")))
        return 0
    except (ClientError, RuntimeError) as e:
        log.error("%s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
