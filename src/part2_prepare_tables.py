"""Part 2 - step 1: (re)generate the small Part 1 Parquet tables used by the stream.

Only the MusicBrainz side of Part 1 is rebuilt here (artist + area), with the
same explicit schemas and the same cleaning rules as src/part1.ipynb:
  - artist_clean : artists with a known area          (id, gid, name, area)
  - area_clean   : all areas                          (id, name, type)
  - artist_country : artist MBID -> origin country    (artist_mbid, artist_name, country)
                     = artist_clean JOIN area_clean WHERE area.type = 1 (country)

The 39M-row listens table of Part 1 is NOT needed and is not recomputed,
so this script runs with the light Spark config (2 cores, 2 GB driver).

Run (inside the jupyter container, from the repo root):
    docker compose exec jupyter python work/src/part2_prepare_tables.py
"""
from pathlib import Path

from pyspark.sql.functions import col
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_light import get_spark

ROOT = Path(__file__).resolve().parents[1]
MBDUMP = ROOT / "data" / "raw" / "mb" / "mbdump"
PROCESSED = ROOT / "data" / "processed"

# Same explicit schemas as Part 1 (MusicBrainz TSV dumps, \N = NULL)
ARTIST_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("gid", StringType()),
    StructField("name", StringType()),
    StructField("sort_name", StringType()),
    StructField("begin_date_year", IntegerType()),
    StructField("begin_date_month", IntegerType()),
    StructField("begin_date_day", IntegerType()),
    StructField("end_date_year", IntegerType()),
    StructField("end_date_month", IntegerType()),
    StructField("end_date_day", IntegerType()),
    StructField("type", IntegerType()),
    StructField("area", IntegerType()),
    StructField("gender", IntegerType()),
    StructField("comment", StringType()),
    StructField("edits_pending", IntegerType()),
    StructField("last_updated", StringType()),
    StructField("ended", StringType()),
    StructField("begin_area", IntegerType()),
    StructField("end_area", IntegerType()),
])

AREA_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("gid", StringType()),
    StructField("name", StringType()),
    StructField("type", IntegerType()),
    StructField("edits_pending", IntegerType()),
    StructField("last_updated", StringType()),
    StructField("begin_date_year", IntegerType()),
    StructField("begin_date_month", IntegerType()),
    StructField("begin_date_day", IntegerType()),
    StructField("end_date_year", IntegerType()),
    StructField("end_date_month", IntegerType()),
    StructField("end_date_day", IntegerType()),
    StructField("ended", StringType()),
    StructField("comment", StringType()),
])

AREA_TYPE_COUNTRY = 1


def read_tsv(spark, name, schema):
    path = MBDUMP / name
    if not path.exists():
        raise SystemExit(f"Missing {path} - run ./get_data.sh first (Part 1).")
    return (spark.read.schema(schema)
            .option("sep", "\t")
            .option("nullValue", "\\N")
            .csv(str(path)))


def main():
    spark = get_spark("DPA-Part2-prepare")
    spark.sparkContext.setLogLevel("WARN")

    artist = read_tsv(spark, "artist", ARTIST_SCHEMA)
    area = read_tsv(spark, "area", AREA_SCHEMA)

    # Part 1 cleaning rules
    artist_clean = artist.dropna(subset=["area"]).select("id", "gid", "name", "area")
    area_clean = area.select("id", "name", "type")

    artist_clean.write.mode("overwrite").parquet(str(PROCESSED / "artist_clean"))
    area_clean.write.mode("overwrite").parquet(str(PROCESSED / "area_clean"))

    # Lookup table used by the streaming join (keyed by the MBID found in the events)
    countries = area_clean.filter(col("type") == AREA_TYPE_COUNTRY)
    artist_country = (
        spark.read.parquet(str(PROCESSED / "artist_clean")).alias("a")
        .join(countries.alias("c"), col("a.area") == col("c.id"))
        .select(col("a.gid").alias("artist_mbid"),
                col("a.name").alias("artist_name"),
                col("c.name").alias("country"))
        .dropDuplicates(["artist_mbid"])
    )
    artist_country.write.mode("overwrite").parquet(str(PROCESSED / "artist_country"))

    # Row counts before / after (for the report)
    n_artist = artist.count()
    n_artist_clean = spark.read.parquet(str(PROCESSED / "artist_clean")).count()
    n_area = spark.read.parquet(str(PROCESSED / "area_clean")).count()
    n_artist_country = spark.read.parquet(str(PROCESSED / "artist_country")).count()

    print(f"artist (raw)        : {n_artist:>10,}")
    print(f"artist_clean        : {n_artist_clean:>10,}  (dropped {n_artist - n_artist_clean:,} without area)")
    print(f"area_clean          : {n_area:>10,}")
    print(f"artist_country      : {n_artist_country:>10,}  (artists whose area is a country)")
    print(f"Written to {PROCESSED}")

    spark.stop()


if __name__ == "__main__":
    main()
