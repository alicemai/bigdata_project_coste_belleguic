# Shared settings for all the scripts of the pipeline.
# Everything comes from environment variables so we don't hardcode our
# Onyxia credentials in the repo (they change every session anyway).
import os

from pyspark.sql import SparkSession

# Onyxia gives us a personal bucket, set it before running:
#   export S3_BUCKET=<your onyxia bucket>
BUCKET = os.environ.get("S3_BUCKET", "")

# Root of the project in S3. Can be overridden with a local folder to test
# without S3, e.g. DATA_ROOT=/tmp/meteo python src/01_bronze_to_silver.py
DATA_ROOT = os.environ.get("DATA_ROOT", f"s3a://{BUCKET}/bigdata_project")

BRONZE = f"{DATA_ROOT}/bronze/meteorite_landings/Meteorite_Landings.csv"
SILVER = f"{DATA_ROOT}/silver/meteorites"
QUARANTINE = f"{DATA_ROOT}/quarantine/meteorites"
GOLD_DECADE = f"{DATA_ROOT}/gold/finds_by_decade_region"
GOLD_SUMMARY = f"{DATA_ROOT}/gold/desert_share_summary"


def get_spark(app_name):
    """Build a SparkSession that can read/write Onyxia S3 (same config as the lab)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
    )

    if DATA_ROOT.startswith("s3a://"):
        endpoint = os.environ["AWS_S3_ENDPOINT"]
        if not endpoint.startswith("http"):
            endpoint = "https://" + endpoint
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
