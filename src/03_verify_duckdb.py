"""Independent verification of the gold result.

We recompute the main numbers with a different engine (DuckDB, module 4) and
directly from the RAW csv in bronze, without using any Spark code or the
silver table. Then we compare with what Spark wrote in gold.

Usage: python src/03_verify_duckdb.py
"""
import os
import sys

import duckdb

import config  # only for the paths

root = config.DATA_ROOT.replace("s3a://", "s3://")
bronze = config.BRONZE.replace("s3a://", "s3://")
gold = config.GOLD_SUMMARY.replace("s3a://", "s3://") + "/*.parquet"

con = duckdb.connect()
if root.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """
        CREATE SECRET onyxia (
            TYPE s3,
            KEY_ID ?, SECRET ?, SESSION_TOKEN ?,
            ENDPOINT ?, URL_STYLE 'path', REGION ?
        )""".replace("?", "'{}'").format(
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ.get("AWS_SESSION_TOKEN", ""),
            os.environ["AWS_S3_ENDPOINT"].replace("https://", ""),
            os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        )
    )

# same business rules as the Spark job, but written from scratch in SQL
con.execute(
    f"""
CREATE TABLE raw AS
SELECT name, nametype, fall,
       CAST("mass (g)" AS DOUBLE) AS mass_g,
       CAST(substr(year, 7, 4) AS INTEGER) AS yr,
       CASE WHEN reclat IS NULL OR (reclat = 0 AND reclong = 0) THEN NULL ELSE reclat END AS lat,
       CASE WHEN reclat IS NULL OR (reclat = 0 AND reclong = 0) THEN NULL ELSE reclong END AS lon,
       trim(regexp_replace(name, '\\s*[A-Z]{{0,3}}\\s*\\d+[A-Za-z]?(,.*)?$', '')) AS place
FROM read_csv('{bronze}', header = true, types = {{'year': 'VARCHAR'}})
"""
)

con.execute(
    """
CREATE TABLE clean AS
SELECT *,
       CASE WHEN lat IS NULL THEN NULL
            WHEN lat <= -60 THEN 'antarctica'
            WHEN lat BETWEEN 15 AND 35 AND lon BETWEEN -17 AND 35 THEN 'hot_desert'
            WHEN lat BETWEEN 12 AND 32 AND lon > 35 AND lon <= 60 THEN 'hot_desert'
            ELSE 'other' END AS region_coords
FROM raw
WHERE nametype <> 'Relict' AND (yr IS NULL OR yr <= 2013)
  AND (lon IS NULL OR abs(lon) <= 180)
"""
)

check = con.execute(
    """
WITH place_region AS (
    SELECT place, arg_max(region_coords, n) AS region_place FROM (
        SELECT place, region_coords, count(*) AS n FROM clean
        WHERE region_coords IS NOT NULL GROUP BY ALL
    ) GROUP BY place
),
labelled AS (
    SELECT c.*,
           coalesce(region_coords,
                    CASE WHEN name LIKE 'Northwest Africa%' OR name LIKE 'Sahara%' THEN 'hot_desert' END,
                    region_place, 'unknown') AS region
    FROM clean c LEFT JOIN place_region USING (place)
)
SELECT region AS "group", count(*) AS n,
       round(median(CASE WHEN mass_g > 0 THEN mass_g END), 2) AS median_mass_g
FROM labelled
WHERE fall = 'Found' AND yr BETWEEN 1970 AND 2013
GROUP BY ALL
UNION ALL
SELECT 'observed_falls_all_years', count(*), round(median(CASE WHEN mass_g > 0 THEN mass_g END), 2)
FROM clean WHERE fall = 'Fell'
ORDER BY n DESC
"""
).df()

spark_gold = con.execute(f"SELECT \"group\", n, median_mass_g FROM read_parquet('{gold}') ORDER BY n DESC").df()

print("DuckDB from raw csv:")
print(check.to_string(index=False))
print("\nSpark gold table:")
print(spark_gold.to_string(index=False))

merged = check.merge(spark_gold, on="group", suffixes=("_duckdb", "_spark"))
merged["same_n"] = merged.n_duckdb == merged.n_spark
merged["same_median"] = (merged.median_mass_g_duckdb - merged.median_mass_g_spark).abs() < 0.01
print("\n" + merged.to_string(index=False))

if len(merged) == len(check) == len(spark_gold) and merged.same_n.all() and merged.same_median.all():
    print("\nVERIFICATION OK: DuckDB and Spark give the same result")
else:
    print("\nVERIFICATION FAILED")
    sys.exit(1)
