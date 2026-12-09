"""Silver -> Gold.

Research question: since 1970, what share of meteorite finds comes from
systematic searches in cold (Antarctica) and hot (Sahara / Arabia) deserts,
and how big are those finds compared to meteorites seen falling?

Outputs:
  - gold/finds_by_decade_region : finds per decade and region + median mass
  - gold/desert_share_summary   : one row per region for 1970-2013 + falls
"""
import time

from pyspark.sql import Window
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

    # 2) many antarctic finds have no coordinates (0,0 in the raw file), but other
    #    finds from the same place do. We take the most common region per place.
    place_region = (
        df.filter(F.col("region_coords").isNotNull())
        .groupBy("place", "region_coords")
        .count()
        .withColumn(
            "rk",
            F.row_number().over(Window.partitionBy("place").orderBy(F.desc("count"), "region_coords")),
        )
        .filter("rk = 1")
        .select("place", F.col("region_coords").alias("region_place"))
    )
    # small table -> broadcast join, no shuffle of the big side
    df = df.join(F.broadcast(place_region), on="place", how="left")

    # 3) "Northwest Africa xxx" and "Sahara xxx" are sold by dealers without exact
    #    location, but we know they come from the Sahara.
    is_sahara_name = F.col("name").startswith("Northwest Africa") | F.col("name").startswith("Sahara")

    df = df.withColumn(
        "region",
        F.coalesce(
            F.col("region_coords"),
            F.when(is_sahara_name, F.lit("hot_desert")),
            F.col("region_place"),
            F.lit("unknown"),
        ),
    ).withColumn(
        "region_source",
        F.when(F.col("region_coords").isNotNull(), "coords")
        .when(is_sahara_name, "name_rule")
        .when(F.col("region_place").isNotNull(), "place_lookup")
        .otherwise("none"),
    )
    df.cache()
    print("where does the region come from:")
    df.groupBy("region_source").count().orderBy("region_source").show()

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

    # gold table 2: share of each region among finds 1970-2013, plus observed falls
    recent = finds.filter(F.col("year").between(START_YEAR, END_YEAR))
    total = recent.count()
    summary = (
        recent.groupBy(F.col("region").alias("group"))
        .agg(
            F.count("*").alias("n"),
            F.round(F.expr("percentile(mass_g, 0.5)"), 2).alias("median_mass_g"),
        )
        .withColumn("share_pct", F.round(F.col("n") / F.lit(total) * 100, 2))
    )
    falls = (
        df.filter(F.col("fall") == "Fell")
        .agg(F.count("*").alias("n"), F.round(F.expr("percentile(mass_g, 0.5)"), 2).alias("median_mass_g"))
        .withColumn("group", F.lit("observed_falls_all_years"))
        .withColumn("share_pct", F.lit(None).cast("double"))
        .select("group", "n", "median_mass_g", "share_pct")
    )
    summary = summary.unionByName(falls).orderBy(F.desc("n"))
    summary.write.mode("overwrite").parquet(config.GOLD_SUMMARY)

    print(f"finds {START_YEAR}-{END_YEAR}: {total}")
    spark.read.parquet(config.GOLD_SUMMARY).orderBy(F.desc("n")).show(truncate=False)
    spark.read.parquet(config.GOLD_DECADE).filter("decade >= 1950").orderBy("decade", "region").show(50)
    print(f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
