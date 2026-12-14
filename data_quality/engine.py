"""Evaluates rules.yaml against a standardised DataFrame.

Two array columns are added: dq_errors (rejecting rules) and dq_warnings (informational).
Everything is a native Spark expression, so there are no Python UDFs and no extra passes.
"""
from __future__ import annotations

import json
from importlib import resources

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def load_config(name: str) -> dict:
    """Read data_quality/<name>. The Glue runtime has no PyYAML, so packaging converts the YAML to
    JSON inside the zip. importlib.resources reads from a folder and from a zip alike."""
    base = resources.files("data_quality")
    packaged = base.joinpath(f"{name}.json")
    if packaged.is_file():
        return json.loads(packaged.read_text("utf-8"))
    import yaml

    return yaml.safe_load(base.joinpath(f"{name}.yaml").read_text("utf-8"))


def load_rules() -> dict:
    return load_config("rules")


def _failures(rules: list[dict], severity: str) -> Column:
    hits = [
        F.when(~F.coalesce(F.expr(r["check"]), F.lit(False)), F.lit(r["name"]))
        for r in rules
        if r["severity"] == severity
    ]
    if not hits:
        return F.array().cast("array<string>")
    return F.array_compact(F.array(*hits))


def apply_rules(df: DataFrame, rules: list[dict]) -> DataFrame:
    return df.withColumn("dq_errors", _failures(rules, "reject")).withColumn(
        "dq_warnings", _failures(rules, "warn")
    )


def add_error(df: DataFrame, condition: Column, name: str) -> DataFrame:
    """Append an error found by a cross-table check. A NULL condition means no error."""
    return df.withColumn(
        "dq_errors",
        F.when(F.coalesce(condition, F.lit(False)), F.array_append("dq_errors", F.lit(name))).otherwise(
            F.col("dq_errors")
        ),
    )


class QualityGateError(RuntimeError):
    """Too many rows were rejected. Nothing has been published for this entity."""


def check_gate(entity: str, source_rows: int, rejected: int, max_pct: float, min_rows: int) -> None:
    if source_rows < min_rows:
        return
    pct = 100.0 * rejected / source_rows
    if pct > max_pct:
        raise QualityGateError(
            f"{entity}: {pct:.2f}% of {source_rows} rows rejected, limit is {max_pct}%. Nothing was published."
        )
