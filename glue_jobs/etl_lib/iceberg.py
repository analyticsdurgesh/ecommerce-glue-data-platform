"""Iceberg table creation, idempotent MERGE, and opt-in maintenance."""
from __future__ import annotations

from pyspark.sql import DataFrame

from etl_lib.runtime import CATALOG, JobContext
from etl_lib.schemas import TABLES

_PROPS = (
    "'format-version'='2', 'write.parquet.compression-codec'='zstd', "
    "'write.target-file-size-bytes'='134217728'"
)


def ensure_tables(ctx: JobContext, prefixes: tuple[str, ...]) -> None:
    # On Glue the database is created by the deploy script, so the job needs no CreateDatabase permission.
    if ctx.env == "local":
        ctx.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{ctx.database}")
    for name, (cols, part, folder) in TABLES.items():
        if not name.startswith(prefixes):
            continue
        partition = f"PARTITIONED BY ({part})" if part else ""
        # The local Hadoop catalog derives paths itself and refuses LOCATION.
        location = f"LOCATION '{ctx.lake_root}/{folder}'" if ctx.env == "glue" else ""
        ctx.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {ctx.table(name)} ({cols}) USING iceberg "
            f"{partition} {location} TBLPROPERTIES ({_PROPS})"
        )


def aligned(ctx: JobContext, df: DataFrame, table: str) -> DataFrame:
    """Select and cast to the table's exact columns, so drift fails here and not mid-write."""
    target = ctx.spark.table(ctx.table(table)).schema
    return df.select([df[f.name].cast(f.dataType).alias(f.name) for f in target.fields])


def merge_latest(ctx: JobContext, df: DataFrame, table: str, key: str) -> None:
    """Upsert one row per key. An older or equal version never overwrites a newer one, which is what
    makes replays, retries and out-of-order arrival safe."""
    aligned(ctx, df, table).createOrReplaceTempView("merge_source")
    ctx.spark.sql(
        f"""
        MERGE INTO {ctx.table(table)} t USING merge_source s ON t.{key} = s.{key}
        WHEN MATCHED AND (s.record_version > t.record_version
             OR (s.record_version = t.record_version AND s.updated_at > t.updated_at)) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""
    )


def merge_quarantine(ctx: JobContext, rejected: DataFrame, table: str) -> None:
    aligned(ctx, rejected, table).createOrReplaceTempView("merge_source")
    ctx.spark.sql(
        f"""
        MERGE INTO {ctx.table(table)} t USING merge_source s ON t.record_hash = s.record_hash
        WHEN MATCHED THEN UPDATE SET t.rejection_reasons = s.rejection_reasons,
             t.is_retryable = s.is_retryable, t.status = 'OPEN', t.attempts = t.attempts + 1,
             t.last_run_id = s.last_run_id, t.last_evaluated_at = s.last_evaluated_at
        WHEN NOT MATCHED THEN INSERT *"""
    )


def resolve_quarantine(ctx: JobContext, resolved: DataFrame, table: str) -> None:
    resolved.select("record_hash").distinct().createOrReplaceTempView("merge_source")
    ctx.spark.sql(
        f"""
        MERGE INTO {ctx.table(table)} t USING merge_source s ON t.record_hash = s.record_hash
        WHEN MATCHED THEN UPDATE SET t.status = 'RESOLVED', t.last_run_id = '{ctx.run_id}',
             t.last_evaluated_at = current_timestamp()"""
    )


def overwrite(ctx: JobContext, df: DataFrame, table: str) -> None:
    """Replace the whole table in one atomic commit. Readers see the old or the new version, never a mix."""
    from pyspark.sql import functions as F

    aligned(ctx, df, table).writeTo(ctx.table(table)).overwrite(F.lit(True))


def maintain(ctx: JobContext, tables: list[str], keep_days: int = 7) -> None:
    """Compact small files and expire old snapshots. Opt-in: expiring snapshots physically deletes
    superseded data files, which also ends time travel beyond keep_days. Raw data is never touched."""
    for t in tables:
        name = f"{ctx.database}.{t}"
        ctx.spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{name}')")
        ctx.spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{name}', "
            f"older_than => timestamp '{_days_ago(keep_days)}', retain_last => 5)"
        )


def _days_ago(days: int) -> str:
    from datetime import datetime, timedelta, timezone

    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
