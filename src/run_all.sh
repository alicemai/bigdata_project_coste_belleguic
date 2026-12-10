#!/usr/bin/env bash
# Runs the full pipeline from the Onyxia VS Code / Jupyter PySpark terminal.
# Every step overwrites its output, so it is safe to run again after a failure
# (restart from the step that failed, e.g. ./src/run_all.sh 2).
set -euo pipefail
cd "$(dirname "$0")"
FROM="${1:-0}"

[ "$FROM" -le 0 ] && bash 00_download_to_s3.sh
[ "$FROM" -le 1 ] && spark-submit 01_bronze_to_silver.py
[ "$FROM" -le 2 ] && spark-submit 02_silver_to_gold.py
[ "$FROM" -le 3 ] && python 03_verify_duckdb.py
aws s3 ls --recursive --human-readable "s3://$S3_BUCKET/bigdata_project/" --endpoint-url "${AWS_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"
