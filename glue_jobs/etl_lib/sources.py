"""Incremental reading of raw CSV files.

ledger (default)  Files are compared with audit_processed_files and recorded there only after Silver has
                  been written. Works per file, so a file landing late in an old ingestion_date folder is
                  still found, and one entity can be replayed without touching the others.
bookmark          Glue Job Bookmarks do the file tracking. Needs the Glue service, and the state advances
                  only when job.commit() runs at the end of the script.

Both are at-least-once: a crash between the Silver write and the state update re-reads the same files.
The version-aware MERGE in iceberg.py is what turns at-least-once reads into exactly-once results.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from etl_lib.runtime import JobContext
from etl_lib.schemas import raw_schema

_FILE_SCHEMA = "entity string, file_path string, size_bytes bigint, modified_ms bigint"


@dataclass
class Batch:
    df: DataFrame
    files: list[tuple] = field(default_factory=list)  # (entity, path, size, modified_ms)


def _list_files(ctx: JobContext, entity: str) -> list[tuple]:
    """List CSV files through the Hadoop API, which handles s3:// and local paths the same way."""
    jvm = ctx.spark._jvm
    root = jvm.org.apache.hadoop.fs.Path(f"{ctx.raw_root}/{entity}")
    fs = root.getFileSystem(ctx.spark._jsc.hadoopConfiguration())
    if not fs.exists(root):
        raise FileNotFoundError(f"No raw folder for {entity}: {ctx.raw_root}/{entity}")
    found, it = [], fs.listFiles(root, True)
    while it.hasNext():
        st = it.next()
        path = st.getPath().toString()
        if path.endswith(".csv"):
            found.append((entity, path, st.getLen(), st.getModificationTime()))
    return found


def _in_range(path: str, upto: str) -> bool:
    day = path.split("ingestion_date=", 1)[-1][:10]
    return not upto or day <= upto


def read_ledger(ctx: JobContext, entity: str, upto: str = "", reprocess: bool = False) -> Batch:
    files = [f for f in _list_files(ctx, entity) if _in_range(f[1], upto)]
    if files and not reprocess:
        done = ctx.spark.table(ctx.table("audit_processed_files")).where(F.col("entity") == entity)
        new = ctx.spark.createDataFrame(files, _FILE_SCHEMA).join(
            done, ["entity", "file_path", "size_bytes", "modified_ms"], "left_anti"
        )
        files = [tuple(r) for r in new.collect()]  # file names only, never data
    if not files:
        return Batch(ctx.spark.createDataFrame([], raw_schema(entity)))
    df = (
        ctx.spark.read.schema(raw_schema(entity))
        .option("header", True)
        .option("enforceSchema", False)  # fail if a file's header differs from the contract
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("escape", '"')
        .csv([f[1] for f in files])
    )
    return Batch(df, files)


def commit_ledger(ctx: JobContext, batch: Batch) -> None:
    if not batch.files:
        return
    (
        ctx.spark.createDataFrame(batch.files, _FILE_SCHEMA)
        .withColumn("run_id", F.lit(ctx.run_id))
        .withColumn("processed_at", F.current_timestamp())
        .coalesce(1)
        .writeTo(ctx.table("audit_processed_files"))
        .append()
    )


def read_bookmark(ctx: JobContext, glue_context, entity: str) -> Batch:
    frame = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [f"{ctx.raw_root}/{entity}/"],
            "recurse": True,
            "groupFiles": "inPartition",  # pack the many small CSVs into fewer tasks
            "groupSize": "67108864",
        },
        format="csv",
        format_options={"withHeader": True},
        transformation_ctx=f"raw_{entity}",  # the key under which the bookmark is stored
    )
    df = frame.toDF()
    if not df.columns:  # nothing new since the last bookmark
        return Batch(ctx.spark.createDataFrame([], raw_schema(entity)))
    expected = [c for c in raw_schema(entity).fieldNames() if c != "_corrupt_record"]
    missing = set(expected) - set(df.columns)
    if missing:
        raise ValueError(f"{entity}: raw files are missing columns {sorted(missing)}")
    return Batch(
        df.select(
            *[F.when(F.col(c) != "", F.col(c)).cast("string").alias(c) for c in expected],
            F.lit(None).cast("string").alias("_corrupt_record"),
        )
    )
