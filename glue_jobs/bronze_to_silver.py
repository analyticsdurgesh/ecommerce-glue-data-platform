"""Bronze to Silver: validate, deduplicate and upsert the five entities.

For each entity, parents before children:
  read new files + retry quarantined rows -> standardise -> rules -> foreign keys -> dedupe
  -> quality gate -> MERGE silver -> MERGE quarantine -> audit -> mark the files processed (last)
"""
from __future__ import annotations

import json
import sys

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from data_quality.engine import add_error, apply_rules, check_gate, load_config, load_rules
from etl_lib import iceberg, sources
from etl_lib.audit import audited_run
from etl_lib.runtime import JobContext, base_parser, build_context, get_logger
from etl_lib.schemas import ENTITY_ORDER, raw_schema
from etl_lib.transforms import standardise, with_raw_identity

log = get_logger("bronze_to_silver")


def read_retryable(ctx: JobContext, entity: str) -> DataFrame:
    """Rows quarantined earlier only because their parent had not arrived. Try them again."""
    return (
        ctx.spark.table(ctx.table(f"quarantine_{entity}"))
        .where("status = 'OPEN' and is_retryable")
        .select(F.from_json("raw_record", raw_schema(entity)).alias("r"))
        .select("r.*")
    )


def parent_keys(ctx: JobContext, parent: str, key: str, accept_quarantined: bool) -> DataFrame:
    keys = ctx.spark.table(ctx.table(f"silver_{parent}")).select(key)
    if accept_quarantined:
        held = ctx.spark.table(ctx.table(f"quarantine_{parent}")).where("status = 'OPEN'")
        keys = keys.union(held.select(F.col("business_key").alias(key)))
    return keys.where(F.col(key).isNotNull()).distinct()


def check_foreign_keys(ctx: JobContext, df: DataFrame, rules: dict, parent_key: dict) -> DataFrame:
    """Left join to a DISTINCT key list, so the join can never multiply rows."""
    for fk in rules.get("foreign_keys", []):
        key = parent_key[fk["parent"]]
        parents = parent_keys(ctx, fk["parent"], key, fk["accept_quarantined_parent"])
        parents = parents.select(F.col(key).alias("_pk"), F.lit(True).alias("_found"))
        df = df.join(parents, df[fk["column"]] == parents["_pk"], "left")
        missing = F.col(fk["column"]).isNotNull() & F.col("_found").isNull()
        df = add_error(df, missing, fk["name"]).drop("_pk", "_found")
    return df


def check_payments(ctx: JobContext, df: DataFrame, rules: dict) -> DataFrame:
    """Two payment checks that need other rows: amount against the order, and double posting."""
    orders = ctx.spark.table(ctx.table("silver_orders")).select(
        F.col("order_id").alias("_oid"), F.col("order_total").alias("_total")
    )  # one row per order, so many payments to one order is safe
    df = df.join(orders, df["order_id"] == orders["_oid"], "left")
    off = F.abs(F.col("transaction_amount") - F.col("_total")) > F.lit(rules["amount_tolerance"])
    df = add_error(df, (F.col("transaction_amount") > 0) & off, "AMOUNT_ORDER_MISMATCH").drop("_oid", "_total")

    # The gateway sometimes posts one transaction under two payment_ids. The lowest id is the original.
    pair = ["order_id", "transaction_reference"]
    known = ctx.spark.table(ctx.table("silver_payments")).select(*pair, "payment_id")
    fresh = df.where(F.size("dq_errors") == 0).select(*pair, "payment_id")
    original = fresh.union(known).groupBy(*pair).agg(F.min("payment_id").alias("_original"))
    df = df.join(original, pair, "left")
    return add_error(df, F.col("payment_id") > F.col("_original"), "DUPLICATE_TRANSACTION").drop("_original")


def rank_versions(df: DataFrame, key: str) -> DataFrame:
    """_copy = 1 marks one row per (key, version). _latest = 1 marks the newest valid version per key.

    Hash partitioning on the key once satisfies both windows, so there is a single shuffle."""
    # Rows without a key must not collapse into one group.
    df = df.withColumn("_key", F.coalesce(F.col(key), F.col("record_hash"))).repartition("_key")
    same_version = Window.partitionBy("_key", "record_version").orderBy(
        (F.size("dq_errors") == 0).desc(), F.col("ingestion_timestamp").asc_nulls_last(), "record_hash"
    )
    df = df.withColumn("_copy", F.row_number().over(same_version))
    usable = (F.col("_copy") == 1) & (F.size("dq_errors") == 0)
    newest = Window.partitionBy("_key").orderBy(
        usable.desc(), F.col("record_version").desc(), F.col("updated_at").desc()
    )
    return df.withColumn("_latest", F.when(usable, F.row_number().over(newest)))


def _reason_counts(df: DataFrame, column: str) -> dict[str, int]:
    rows = df.where("_copy = 1").select(F.explode(column).alias("r")).groupBy("r").count().collect()
    return {r["r"]: r["count"] for r in rows}


def measure(df: DataFrame) -> dict:
    first, good = F.col("_copy") == 1, F.size("dq_errors") == 0
    n = lambda cond: F.coalesce(F.sum(cond.cast("bigint")), F.lit(0))  # noqa: E731
    m = df.agg(
        n(~F.col("_retried")).alias("source_records"),
        n(F.col("_retried")).alias("retried_records"),
        n(first & good).alias("valid_records"),
        n(first & ~good).alias("invalid_records"),
        n(~first).alias("duplicate_records"),
        n(first & good & (F.col("_latest") != 1)).alias("superseded_records"),
        n(first & good & (F.size("dq_warnings") > 0)).alias("warning_records"),
        n(F.col("_is_late")).alias("late_arriving_records"),
    ).first().asDict()
    total = m["source_records"] + m["retried_records"]
    if total != m["valid_records"] + m["invalid_records"] + m["duplicate_records"]:
        raise RuntimeError(f"Row accounting does not balance: {m}")  # a join multiplied or lost rows
    m["rejection_pct"] = round(100.0 * m["invalid_records"] / total, 4) if total else 0.0
    m["rejection_reasons"] = _reason_counts(df, "dq_errors")
    m["warning_reasons"] = _reason_counts(df, "dq_warnings")
    return m


def remove_late_duplicates(ctx: JobContext) -> int:
    """Covers the rare case where the copy reached Silver in an earlier run than its original."""
    t = ctx.table("silver_payments")
    extra = ctx.spark.sql(
        f"""SELECT p.payment_id FROM {t} p JOIN (
              SELECT order_id, transaction_reference, min(payment_id) AS original FROM {t}
              GROUP BY order_id, transaction_reference HAVING count(*) > 1) d
            ON p.order_id = d.order_id AND p.transaction_reference = d.transaction_reference
            WHERE p.payment_id > d.original"""
    ).cache()
    count = extra.count()
    if count:
        extra.createOrReplaceTempView("merge_source")
        ctx.spark.sql(f"MERGE INTO {t} t USING merge_source s ON t.payment_id = s.payment_id WHEN MATCHED THEN DELETE")
    extra.unpersist()
    return count


def process(ctx: JobContext, entity: str, batch: sources.Batch, config: dict, ref: dict) -> dict:
    rules, defaults = config[entity], config["defaults"]
    key = rules["business_key"]
    parent_key = {e: config[e]["business_key"] for e in ENTITY_ORDER}

    raw = batch.df.withColumn("_retried", F.lit(False))
    raw = raw.unionByName(read_retryable(ctx, entity).withColumn("_retried", F.lit(True)))
    df = with_raw_identity(raw, exclude=("_retried",))  # the flag is ours, not the source's
    df = standardise(entity, df, ref, defaults)
    df = apply_rules(df, rules["rules"])
    df = check_foreign_keys(ctx, df, rules, parent_key)
    if entity == "payments":
        df = check_payments(ctx, df, rules)
    df = rank_versions(df, key).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        m = measure(df)
        total = m["source_records"] + m["retried_records"]
        if total:
            check_gate(entity, total, m["invalid_records"], rules["max_rejection_pct"], defaults["gate_min_rows"])
            publish(ctx, entity, key, df, rules)
        if entity == "payments" and total:
            m["late_duplicates_removed"] = remove_late_duplicates(ctx)
        m["files_processed"] = len(batch.files)
        write_dq_result(ctx, entity, m)
        return m
    finally:
        df.unpersist()


def publish(ctx: JobContext, entity: str, key: str, df: DataFrame, rules: dict) -> None:
    now = F.current_timestamp()
    latest = (
        df.where("_latest = 1")
        .withColumn("is_late_arriving", F.col("_is_late"))
        .withColumn("etl_run_id", F.lit(ctx.run_id))
        .withColumn("etl_processed_at", now)
    )
    iceberg.merge_latest(ctx, latest, f"silver_{entity}", key)

    fk_names = [fk["name"] for fk in rules.get("foreign_keys", [])]
    only_missing_parent = F.size(F.array_except("dq_errors", F.array(*[F.lit(n) for n in fk_names]))) == 0
    rejected = df.where((F.col("_copy") == 1) & (F.size("dq_errors") > 0)).select(
        "record_hash",
        F.col(key).alias("business_key"),
        F.col("record_version").cast("string").alias("record_version"),
        F.col("dq_errors").alias("rejection_reasons"),
        (only_missing_parent if fk_names else F.lit(False)).alias("is_retryable"),
        F.lit("OPEN").alias("status"),
        F.lit(1).alias("attempts"),
        "raw_record",
        F.lit(ctx.run_id).alias("first_run_id"),
        F.lit(ctx.run_id).alias("last_run_id"),
        now.alias("first_quarantined_at"),
        now.alias("last_evaluated_at"),
    )
    iceberg.merge_quarantine(ctx, rejected, f"quarantine_{entity}")
    # Anti-join on the hash: a replay can read the same row from both the file and the quarantine.
    cleared = df.where("_retried").join(rejected, "record_hash", "left_anti")
    iceberg.resolve_quarantine(ctx, cleared, f"quarantine_{entity}")


def write_dq_result(ctx: JobContext, entity: str, m: dict) -> None:
    table = ctx.table("audit_dq_results")
    schema = ctx.spark.table(table).schema
    row = {**m, "run_id": ctx.run_id, "entity": entity}
    df = ctx.spark.createDataFrame(
        [tuple(row.get(f.name) for f in schema.fields)], schema
    ).withColumn("processed_at", F.current_timestamp())
    df.writeTo(table).append()


def run(ctx: JobContext, source_mode: str = "ledger", upto: str = "", reprocess: bool = False,
        maintenance: bool = False) -> dict:
    config, ref = load_rules(), load_config("reference")
    glue_context = glue_job = None
    if source_mode == "bookmark":
        # Imported here because awsglue exists only in the Glue runtime.
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from awsglue.utils import getResolvedOptions

        resolved = getResolvedOptions(sys.argv, ["JOB_NAME"])
        glue_context = GlueContext(ctx.spark.sparkContext)
        glue_job = Job(glue_context)
        glue_job.init(resolved["JOB_NAME"], resolved)

    iceberg.ensure_tables(ctx, ("silver_", "quarantine_", "audit_"))
    with audited_run(ctx) as details:
        for entity in ENTITY_ORDER:
            if source_mode == "bookmark":
                batch = sources.read_bookmark(ctx, glue_context, entity)
            else:
                batch = sources.read_ledger(ctx, entity, upto, reprocess)
            details[entity] = process(ctx, entity, batch, config, ref)
            sources.commit_ledger(ctx, batch)  # last step: a crash before this re-reads the files
            log.info("%s %s", entity, json.dumps(details[entity]))
        if maintenance:
            iceberg.maintain(ctx, [f"silver_{e}" for e in ENTITY_ORDER])
    if glue_job:
        glue_job.commit()
    return details


def main(argv: list[str]) -> None:
    p = base_parser()
    p.add_argument("--SOURCE_MODE", choices=["ledger", "bookmark"], default="ledger")
    p.add_argument("--INGEST_UPTO", default="", help="only read ingestion_date folders up to this day")
    p.add_argument("--REPROCESS", choices=["true", "false"], default="false", help="ignore the file ledger")
    p.add_argument("--RUN_MAINTENANCE", choices=["true", "false"], default="false")
    args, _ = p.parse_known_args(argv)
    if not args.RAW_ROOT:
        p.error("--RAW_ROOT is required")
    run(build_context(args), args.SOURCE_MODE, args.INGEST_UPTO.strip(), args.REPROCESS == "true",
        args.RUN_MAINTENANCE == "true")


if __name__ == "__main__":
    main(sys.argv[1:])
