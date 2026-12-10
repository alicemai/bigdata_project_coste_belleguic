# Evidence

Each screenshot is a full-screen capture: the Windows clock (date and time) is visible in the taskbar, and the terminal shows our namespace with `date; echo "namespace: $KUBERNETES_NAMESPACE"` run just before each command.
Evidence run: namespace and bucket `user-a-coste-ece`, Spark options as in the README.

| File | What it shows | Command / place |
|---|---|---|
| `01_onyxia_service.png` | Our running Vscode-pyspark service in Onyxia | Onyxia → My services |
| `02_s3_bronze.png` | Raw CSV checked (sha256 OK, 4,978,151 bytes) and uploaded to bronze | `bash src/00_download_to_s3.sh` |
| `03_bronze_to_silver_run.png` | Spark trace: data quality report, 45,638 silver + 78 quarantine rows | `spark-submit ... src/01_bronze_to_silver.py` |
| `04_spark_ui.png` | Spark UI of the benchmark run (application, Spark version, start time) | `/proxy/4040/jobs/` of the service, during step 08 |
| `04b_spark_ui_jobs.png` | Spark UI: list of completed jobs of the benchmark run | same page, scrolled down |
| `05_silver_to_gold_run.png` | Spark trace: region sources and the final gold table | `spark-submit ... src/02_silver_to_gold.py` |
| `05b_silver_to_gold_decades.png` | Gold table of finds per decade and region | same run, scrolled down |
| `06_s3_all_layers.png` | Bucket content: bronze, silver, quarantine, gold | `aws s3 ls --recursive --human-readable s3://$S3_BUCKET/bigdata_project/ --endpoint-url $AWS_ENDPOINT_URL` |
| `07_verification_duckdb.png` | Independent verification: `VERIFICATION OK` | `python src/03_verify_duckdb.py` |
| `08_benchmark.png` | Measurements used in the report | `spark-submit ... src/04_benchmark.py` |
