#!/usr/bin/env bash
# Run both jobs inside the official AWS Glue 5.0 container. Uses no AWS account and costs nothing.
#
#   scripts/run_local.sh                      full dataset
#   scripts/run_local.sh data/small_lake      a smaller generated dataset
#   scripts/run_local.sh <dataset> --INGEST_UPTO 2026-03-31     extra arguments go to the Silver job
#
# Raw files and tables live in a Docker volume because thousands of small files are slow on a Mac mount.
# Delete the volume to start from empty:  docker volume rm ecom-<dataset folder name>
set -euo pipefail
cd "$(dirname "$0")/.."
DATASET="${1:-data/ecommerce_lake}"; [ $# -gt 0 ] && shift
IMAGE=public.ecr.aws/glue/aws-glue-libs:5
VOLUME="ecom-$(basename "$DATASET")"
.venv/bin/python scripts/package.py

if ! docker volume inspect "$VOLUME" >/dev/null 2>&1; then
  docker volume create "$VOLUME" >/dev/null
  tar -C "$DATASET" -cf - raw | docker run --rm -i -u root -v "$VOLUME":/lake "$IMAGE" \
    -c 'tar -xf - -C /lake && mkdir -p /lake/warehouse && chown -R hadoop /lake'
fi

docker run --rm -i -v "$VOLUME":/lake -v "$PWD":/project:ro \
  -e AWS_REGION=ap-southeast-2 -e ECOM_SPARK_MASTER="${ECOM_SPARK_MASTER:-local[6]}" \
  -e ECOM_DRIVER_MEMORY="${ECOM_DRIVER_MEMORY:-3g}" \
  "$IMAGE" -c '
    set -euo pipefail
    export ECOM_ICEBERG_JAR=$(ls /usr/share/aws/iceberg/lib/iceberg-spark-runtime-3.5_2.12-*.jar | head -1)
    PY4J=$(ls /usr/lib/spark/python/lib/py4j-*.zip)
    export PYTHONPATH=/project/dist/etl_lib.zip:/usr/lib/spark/python:$PY4J:$PYTHONPATH
    cd /tmp
    cp /project/glue_jobs/bronze_to_silver.py /project/glue_jobs/silver_to_gold.py .
    python3 bronze_to_silver.py --ENV local --JOB_NAME bronze_to_silver --RAW_ROOT /lake/raw --LAKE_ROOT /lake/warehouse "$@"
    python3 silver_to_gold.py --ENV local --JOB_NAME silver_to_gold --LAKE_ROOT /lake/warehouse
  ' bash "$@"
