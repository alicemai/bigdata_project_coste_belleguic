"""Bronze -> Silver.

Reads the raw CSV from S3 with an explicit schema, cleans it, and writes:
  - silver/meteorites  : clean typed data (Parquet)
  - quarantine/...     : rows we refuse to use, with the reason (Parquet)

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

# The catalogue was exported in 2013, so a year after that is a typo.
MAX_YEAR = 2013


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

    # ---- data quality checks -------------------------------------------------
    # count the problems before we fix anything (numbers go in the report)
    checks = df.select(
        F.sum(F.col("mass_g").isNull().cast("int")).alias("mass_null"),
        F.sum((F.col("mass_g") == 0).cast("int")).alias("mass_zero"),
        F.sum(F.col("year").isNull().cast("int")).alias("year_null"),
        F.sum((F.col("year") > MAX_YEAR).cast("int")).alias("year_in_future"),
        F.sum(F.col("reclat").isNull().cast("int")).alias("coords_null"),
        F.sum(((F.col("reclat") == 0) & (F.col("reclong") == 0)).cast("int")).alias("coords_0_0"),
        F.sum((F.abs("reclong") > 180).cast("int")).alias("longitude_out_of_range"),
        F.sum((F.col("nametype") == "Relict").cast("int")).alias("relict"),
    )
    print("data quality report (bronze):")
    checks.show(truncate=False)

    # 1. a quarantined row is kept apart with its reason, we don't just drop it
    df = df.withColumn(
        "reject_reason",
        F.when(F.col("year") > MAX_YEAR, F.lit("year_after_catalogue_export"))
        .when(F.abs("reclong") > 180, F.lit("longitude_out_of_range"))  # Meridiani Planum is on Mars!
        .when(F.col("nametype") == "Relict", F.lit("relict_heavily_altered"))
        .when(F.col("id").isNull(), F.lit("missing_id")),
    )
    quarantine = df.filter(F.col("reject_reason").isNotNull())
    clean = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")

    # 2. (0,0) is "Null Island": it is a placeholder, not a real location
    clean = clean.withColumn(
        "has_coords",
        F.col("reclat").isNotNull() & ~((F.col("reclat") == 0) & (F.col("reclong") == 0)),
    )
    clean = clean.withColumn("reclat", F.when(F.col("has_coords"), F.col("reclat"))).withColumn(
        "reclong", F.when(F.col("has_coords"), F.col("reclong"))
    )

    # 3. mass = 0 g is impossible -> unknown
    clean = clean.withColumn("mass_g", F.when(F.col("mass_g") > 0, F.col("mass_g")))

    # 4. ids should be unique, keep one row per id just in case
    clean = clean.dropDuplicates(["id"])

    clean.write.mode("overwrite").parquet(config.SILVER)
    quarantine.write.mode("overwrite").parquet(config.QUARANTINE)

    n_clean = spark.read.parquet(config.SILVER).count()
    n_quar = spark.read.parquet(config.QUARANTINE).count()
    print(f"silver rows: {n_clean}, quarantine rows: {n_quar}, total: {n_clean + n_quar}")
    spark.read.parquet(config.QUARANTINE).groupBy("reject_reason").count().show(truncate=False)
    assert n_clean + n_quar == n_raw, "we lost rows between bronze and silver!"
    print(f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
