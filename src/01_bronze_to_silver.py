"""Bronze -> Silver.

Reads the raw CSV from S3 with an explicit schema, cleans it, and writes:
  - silver/meteorites  : typed data (Parquet)
TODO: data quality checks

Usage: spark-submit src/01_bronze_to_silver.py
"""
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

import config

# Explicit schema (we saw in class that inferSchema does an extra pass and can
# change types silently). "year" is read as string because the format is
# "01/01/1880 12:00:00 AM" and we parse it ourselves.
RAW_SCHEMA = StructType(
    [
        StructField("name", StringType(), True),
        StructField("id", IntegerType(), True),
        StructField("nametype", StringType(), True),
        StructField("recclass", StringType(), True),
        StructField("mass_g", DoubleType(), True),
        StructField("fall", StringType(), True),
        StructField("year", StringType(), True),
        StructField("reclat", DoubleType(), True),
        StructField("reclong", DoubleType(), True),
        StructField("geolocation", StringType(), True),
    ]
)


def main():
    spark = config.get_spark("meteorites-bronze-to-silver")
    t0 = time.time()

    raw = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")  # fail if a value can't be cast instead of a silent null
        .schema(RAW_SCHEMA)
        .csv(config.BRONZE)
    )
    n_raw = raw.count()
    print(f"bronze rows: {n_raw}")

    df = (
        raw.withColumn("year", F.year(F.to_timestamp("year", "MM/dd/yyyy hh:mm:ss a")))
        # place = name without the sample number, ex "Yamato 791024" -> "Yamato".
        # We need it later to find the region when coordinates are missing.
        .withColumn(
            "place",
            F.trim(F.regexp_replace("name", r"\s*[A-Z]{0,3}\s*\d+[A-Za-z]?(,.*)?$", "")),
        )
        .drop("geolocation")  # same info as reclat/reclong
        .withColumn("_ingested_at", F.current_timestamp())
    )

    clean = df
    clean.write.mode("overwrite").parquet(config.SILVER)
    n_clean = spark.read.parquet(config.SILVER).count()
    print(f"silver rows: {n_clean}")
    spark.read.parquet(config.SILVER).show(5)
    print(f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
