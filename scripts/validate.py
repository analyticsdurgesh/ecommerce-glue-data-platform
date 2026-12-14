"""Compare Gold, read through Athena, with numbers recomputed from the local raw CSVs."""
from __future__ import annotations

import argparse
import sys
from decimal import Decimal

from botocore.exceptions import ClientError

from athena_query import run_sql
from aws_common import ROOT, get_logger, load_config
from expected_metrics import GOLD_SQL, expected

log = get_logger("validate")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--upto", default="", help="the last ingestion_date that has been processed in AWS")
    args = ap.parse_args()
    try:
        want = expected(ROOT / load_config()["ingestion"]["source_dir"], args.upto)
        header, rows = run_sql(GOLD_SQL.format(db=""))
    except (ClientError, RuntimeError) as e:
        log.error("%s", e)
        return 1
    got, bad = dict(zip(header, rows[0])), 0
    print(f"{'metric':<24}{'source CSVs':>20}{'Athena Gold':>20}  result")
    for k, v in want.items():
        ok = Decimal(got[k]) == Decimal(v)
        bad += not ok
        print(f"{k:<24}{v:>20}{got[k]:>20}  {'MATCH' if ok else 'DIFFERENT'}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
