"""Silver -> Gold.

Research question: since 1970, what share of meteorite finds comes from
systematic searches in cold (Antarctica) and hot (Sahara / Arabia) deserts,
and how big are those finds compared to meteorites seen falling?

Outputs:
  - gold/finds_by_decade_region : finds per decade and region + median mass
"""
import time

from pyspark.sql import functions as F

import config

START_YEAR = 1970
END_YEAR = 2013


def region_from_coords(lat, lon):
    """Very simple boxes, good enough for our question."""
    return (
        F.when(lat <= -60, "antarctica")
        # Sahara
        .when(lat.between(15, 35) & lon.between(-17, 35), "hot_desert")
        # Arabian peninsula (Oman, Saudi Arabia...)
        .when(lat.between(12, 32) & (lon > 35) & (lon <= 60), "hot_desert")
        .otherwise("other")
    )


def main():
    spark = config.get_spark("meteorites-silver-to-gold")
    t0 = time.time()
    df = spark.read.parquet(config.SILVER)

    # 1) region for rows that have real coordinates
    df = df.withColumn(
        "region_coords",
        F.when(F.col("has_coords"), region_from_coords(F.col("reclat"), F.col("reclong"))),
    )

    df = df.withColumn("region", F.coalesce(F.col("region_coords"), F.lit("unknown")))
    df.cache()
    print("rows per region:")
    df.groupBy("region").count().show()

    finds = df.filter((F.col("fall") == "Found") & F.col("year").isNotNull())

    # gold table 1: finds per decade and region
    by_decade = (
        finds.withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
        .groupBy("decade", "region")
        .agg(
            F.count("*").alias("n_finds"),
            F.round(F.expr("percentile(mass_g, 0.5)"), 2).alias("median_mass_g"),
        )
        .orderBy("decade", "region")
    )
    by_decade.write.mode("overwrite").parquet(config.GOLD_DECADE)

    spark.read.parquet(config.GOLD_DECADE).filter("decade >= 1950").orderBy("decade", "region").show(50)
    print(f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
