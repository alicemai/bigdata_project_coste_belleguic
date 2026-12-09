"""Small measurements for the "alternatives considered" part of the report.

1. inferSchema vs explicit schema (read + count of the raw CSV)
2. CSV vs Parquet: size on S3 and time of the same aggregation
3. spark.sql.shuffle.partitions = 200 (default) vs 4 on our small data
4. pandas on one core for the same aggregation (is Spark even needed at 5 MB?)

Each measure is repeated RUNS times and we keep the median.
Usage: spark-submit src/04_benchmark.py
"""
import importlib
import os
import statistics
import subprocess
import time

from pyspark.sql import functions as F

import config

bts = importlib.import_module("01_bronze_to_silver")  # to reuse RAW_SCHEMA
RUNS = int(os.environ.get("RUNS", "5"))


def timed(fn):
    fn()  # warm-up run (JVM, file listing cache...), not counted
    times = []
    for _ in range(RUNS):
        t = time.time()
        fn()
        times.append(time.time() - t)
    return statistics.median(times)


def folder_size(path):
    """Size in bytes of a file or folder, on S3 (aws cli) or local disk."""
    if path.startswith("s3a://"):
        endpoint = os.environ.get("AWS_ENDPOINT_URL") or "https://" + os.environ["AWS_S3_ENDPOINT"]
        out = subprocess.run(
            ["aws", "s3", "ls", "--recursive", "--summarize", path.replace("s3a://", "s3://"),
             "--endpoint-url", endpoint],
            capture_output=True, text=True,
        ).stdout
        # last lines look like "Total Size: 4978151"
        return int(out.split("Total Size:")[1].split()[0])
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(path) for f in fs)


def main():
    spark = config.get_spark("meteorites-benchmark")
    results = []

    # 1. schema
    t_infer = timed(
        lambda: spark.read.option("header", True).option("inferSchema", True).csv(config.BRONZE).count()
    )
    t_explicit = timed(lambda: spark.read.option("header", True).schema(bts.RAW_SCHEMA).csv(config.BRONZE).count())
    results += [("read csv, inferSchema=True", t_infer), ("read csv, explicit StructType", t_explicit)]

    # 2. CSV vs Parquet, same query: finds per decade
    def agg_csv():
        (
            spark.read.option("header", True).schema(bts.RAW_SCHEMA).csv(config.BRONZE)
            .filter(F.col("fall") == "Found")
            .groupBy(F.substring("year", 7, 3).alias("decade")).count().collect()
        )

    def agg_parquet():
        (
            spark.read.parquet(config.SILVER)
            .filter(F.col("fall") == "Found")
            .groupBy((F.floor(F.col("year") / 10)).alias("decade")).count().collect()
        )

    results += [("aggregation on bronze CSV", timed(agg_csv)), ("aggregation on silver Parquet", timed(agg_parquet))]

    # 3. shuffle partitions
    for n in ["200", "4"]:
        spark.conf.set("spark.sql.shuffle.partitions", n)
        results.append((f"aggregation Parquet, shuffle.partitions={n}", timed(agg_parquet)))
    spark.conf.set("spark.sql.shuffle.partitions", "200")

    # 4. pandas (single process), on a local copy of the raw file
    import pandas as pd

    local = os.environ.get("LOCAL_RAW", os.path.expanduser("~/work/raw/Meteorite_Landings.csv"))
    if os.path.exists(local):
        def agg_pandas():
            d = pd.read_csv(local)
            d[d.fall == "Found"].groupby(d.year.str[6:9]).size()

        results.append(("same aggregation in pandas (local file)", timed(agg_pandas)))

    print(f"\nmedian of {RUNS} runs, master={spark.sparkContext.master}")
    for label, t in results:
        print(f"{label:<45} {t:7.3f} s")

    print("\nsizes:")
    print(f"bronze csv      {folder_size(config.BRONZE) / 1e6:6.2f} MB")
    print(f"silver parquet  {folder_size(config.SILVER) / 1e6:6.2f} MB")
    spark.stop()


if __name__ == "__main__":
    main()
