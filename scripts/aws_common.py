"""Configuration, session and logging shared by the AWS scripts. Credentials come only from the profile."""
from __future__ import annotations

import logging
import os
from functools import lru_cache
from pathlib import Path

import boto3
import yaml
from botocore.config import Config

ROOT = Path(__file__).resolve().parent.parent


@lru_cache
def load_config() -> dict:
    cfg = yaml.safe_load((ROOT / "config" / "project_config.yaml").read_text("utf-8"))
    local = ROOT / "config" / "local.yaml"  # optional personal settings, ignored by git
    if local.exists():
        for section, values in (yaml.safe_load(local.read_text("utf-8")) or {}).items():
            cfg[section].update(values)
    # CloudShell is already signed in, so no profile is needed there.
    default = "" if os.environ.get("AWS_EXECUTION_ENV") == "CloudShell" else cfg["aws"]["profile"]
    cfg["aws"]["profile"] = os.environ.get("AWS_PROFILE", default)
    cfg["aws"]["region"] = os.environ.get("AWS_REGION", cfg["aws"]["region"])
    cfg["s3"]["bucket"] = os.environ.get("ECOM_BUCKET", cfg["s3"]["bucket"])
    if "{account_id}" in cfg["s3"]["bucket"]:  # bucket names are global, so default to one per account
        cfg["s3"]["bucket"] = cfg["s3"]["bucket"].replace("{account_id}", account_id(cfg["aws"]))
    return cfg


def new_session(aws: dict) -> boto3.Session:
    """An empty profile means: use whatever the environment provides, as AWS CloudShell does."""
    if not aws["profile"]:
        os.environ.pop("AWS_PROFILE", None)  # boto3 treats an empty value as a profile named ""
    return boto3.Session(profile_name=aws["profile"] or None, region_name=aws["region"])


def account_id(aws: dict) -> str:
    return new_session(aws).client("sts").get_caller_identity()["Account"]


@lru_cache
def session() -> boto3.Session:
    return new_session(load_config()["aws"])


@lru_cache
def client(service: str):
    return session().client(
        service, config=Config(retries={"mode": "standard", "total_max_attempts": 6}, max_pool_connections=64)
    )


def get_logger(name: str) -> logging.Logger:
    (ROOT / "logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(ROOT / "logs" / f"{name}.log")],
    )
    logging.getLogger("botocore").setLevel(logging.WARNING)
    return logging.getLogger(name)
