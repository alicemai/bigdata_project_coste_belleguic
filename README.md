# Where are meteorites found? A PySpark pipeline on Onyxia

## Authors
- COSTE Alice
- BELLEGUIC Paul

## Prerequisites
Onyxia **Vscode-pyspark**, Bash, AWS CLI and valid S3 credentials. Tested with Spark 4.1.1, Python 3.13 and DuckDB 1.5.6. Python dependencies are in `src/requirements.txt`; the service must provide PySpark and Hadoop S3A. Refresh the Onyxia S3 profile when credentials expire.

## Dataset
**Meteorite Landings**, The Meteoritical Society, published by [NASA](https://data.nasa.gov/dataset/meteorite-landings). Downloaded **2026-12-08**: **4,978,151 bytes**, **45,716 rows**, **10 columns**, CSV. The NASA catalogue lists the licence as **not specified**. The [CSV mirror](https://media.githubusercontent.com/media/count/hackathons/master/Space/Data/Meteorite_Landings.csv) and full SHA-256 are in `src/00_download_to_s3.sh`, which checks the file before upload.

## Problem statement
Among meteorites found on Earth in 1970–2013, what share comes from cold (Antarctica) and hot (Sahara, Arabia) deserts? How does their median mass compare with observed falls from all years in the catalogue? The analysis describes discovery patterns in the catalogue.

## S3 paths
Validated buckets: `user-p-belleguic-ece` and `user-a-coste-ece` (evidence run). All prefixes are under `s3://$S3_BUCKET/bigdata_project/`; use your own bucket to reproduce.

| Layer | Prefix | Format |
|---|---|---|
| Bronze | `bronze/meteorite_landings/Meteorite_Landings.csv` | CSV |
| Silver | `silver/meteorites/` | Parquet |
| Quarantine | `quarantine/meteorites/` | Parquet |
| Gold | `gold/finds_by_decade_region/`, `gold/desert_share_summary/` | Parquet |

## Reproduction
Clone this repository and run from its root in the Onyxia terminal:

```bash
export S3_BUCKET="$KUBERNETES_NAMESPACE" SPARK_MASTER='local[2]'
export AWS_S3_ENDPOINT=s3.seaweedfs.adm.adaltas.cloud
export AWS_ENDPOINT_URL="https://$AWS_S3_ENDPOINT"
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
eval "$(aws configure export-credentials --profile default --format env)"
pip install -r src/requirements.txt
bash src/00_download_to_s3.sh
spark-submit --driver-memory 512m --conf spark.sql.shuffle.partitions=4 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 src/01_bronze_to_silver.py
spark-submit --driver-memory 512m --conf spark.sql.shuffle.partitions=4 \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 src/02_silver_to_gold.py
python src/03_verify_duckdb.py
```

Expected: **45,638 Silver + 78 quarantined = 45,716 Bronze**, then **`VERIFICATION OK`**. DuckDB independently recomputes counts and medians from Bronze and compares them with Spark Gold.

**Restart:** rerun the failed command; Spark overwrites its output. `bash src/run_all.sh` runs steps 0–3 with the service's default Spark launch settings; `bash src/run_all.sh 2` resumes at Gold. On a memory-limited service, use the explicit commands above. Benchmark: run `src/04_benchmark.py` with the same Spark options and record your measured timings.

**Optional Kubernetes execution:** setup commands and required quota are in `k8s/pipeline-job.yaml`; the Job has not yet been executed in this namespace. Numbered execution screenshots will be added to `evidence/` in the final evidence commit.
