"""Job arguments and Spark session. The only module that knows local from Glue."""
from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from dataclasses import dataclass

from pyspark.sql import SparkSession

CATALOG = "glue_catalog"
LOCAL_ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1"  # the version in Glue 5.0


@dataclass(frozen=True)
class JobContext:
    spark: SparkSession
    env: str
    database: str
    raw_root: str
    lake_root: str
    run_id: str
    job_name: str

    def table(self, name: str) -> str:
        return f"{CATALOG}.{self.database}.{name}"


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(
        stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    return logging.getLogger(name)


def base_parser() -> argparse.ArgumentParser:
    """Glue passes job parameters as --KEY value, so plain argparse works in both places."""
    p = argparse.ArgumentParser(allow_abbrev=False)
    p.add_argument("--ENV", choices=["glue", "local"], default="glue")
    p.add_argument("--RAW_ROOT", default="")
    p.add_argument("--LAKE_ROOT", required=True)
    p.add_argument("--DATABASE", default="ecommerce_db")
    p.add_argument("--JOB_NAME", default="local")
    p.add_argument("--JOB_RUN_ID", default="")
    return p


def _iceberg_jar() -> tuple[str, str]:
    jar = os.environ.get("ECOM_ICEBERG_JAR")
    return ("spark.jars", jar) if jar else ("spark.jars.packages", LOCAL_ICEBERG)


def build_spark(app: str, env: str, lake_root: str) -> SparkSession:
    cat = f"spark.sql.catalog.{CATALOG}"
    b = (
        SparkSession.builder.appName(app)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        # Source timestamps carry no zone. UTC keeps them exactly as written.
        .config("spark.sql.session.timeZone", "UTC")
        # Unparseable dates become NULL (and are then caught by a rule) instead of failing the job.
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
    )
    if env == "glue":
        b = (
            b.config(f"{cat}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
            .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{cat}.warehouse", lake_root)
        )
    else:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers must match the driver
        b = (
            b.master(os.environ.get("ECOM_SPARK_MASTER", "local[*]"))
            # The Glue container already holds its own Iceberg build. Elsewhere, fetch the same version.
            .config(*_iceberg_jar())
            .config("spark.driver.memory", os.environ.get("ECOM_DRIVER_MEMORY", "4g"))
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "24")
            .config(f"{cat}.type", "hadoop")
            .config(f"{cat}.warehouse", lake_root)
        )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_context(args: argparse.Namespace) -> JobContext:
    return JobContext(
        spark=build_spark(args.JOB_NAME, args.ENV, args.LAKE_ROOT.rstrip("/")),
        env=args.ENV,
        database=args.DATABASE,
        raw_root=args.RAW_ROOT.rstrip("/"),
        lake_root=args.LAKE_ROOT.rstrip("/"),
        run_id=args.JOB_RUN_ID or f"local-{uuid.uuid4().hex[:12]}",
        job_name=args.JOB_NAME,
    )
