# transform.py
import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

def spark_session():
    return (
        SparkSession.builder
        .appName("imdb-etl")  # or keep your specific app name per file
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )

def main():
    ROOT = Path(__file__).resolve().parents[1]
    data_dir = ROOT / "Data"
    staged_csv = data_dir / "_staged/imdb_top_1000.csv"
    fallback_csv = data_dir / "imdb_top_1000.csv"
    in_csv = staged_csv if staged_csv.exists() else fallback_csv

    out_dir = ROOT / "Processed" / "stage1"
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = spark_session()

    # Read all as strings to clean safely
    raw = spark.read.csv(str(in_csv), header=True, inferSchema=False)

    # Helpers for casting
    to_int     = lambda c: F.regexp_replace(F.col(c), r"[^0-9-]", "").cast(T.IntegerType())
    to_bigint  = lambda c: F.regexp_replace(F.col(c), r"[^0-9-]", "").cast(T.LongType())
    to_double  = lambda c: F.regexp_replace(F.col(c), r"[^0-9\.-]", "").cast(T.DoubleType())

    # Parse runtime like "142 min" -> 142
    runtime_min = F.regexp_extract(F.coalesce(F.col("Runtime"), F.lit("")), r"(\d+)", 1).cast(T.IntegerType())

    # Split genres into array
    genres_arr = F.split(F.coalesce(F.col("Genre"), F.lit("")), r"\s*,\s*")

    # Join stars into single text
    stars_txt = F.concat_ws(", ", F.col("Star1"), F.col("Star2"), F.col("Star3"), F.col("Star4"))

    # Stable movie_id (hash of title+year+director)
    movie_id = F.sha2(
        F.concat_ws("||",
            F.coalesce(F.col("Series_Title"), F.lit("")),
            F.coalesce(F.col("Released_Year"), F.lit("")),
            F.coalesce(F.col("Director"), F.lit(""))
        ), 256
    )

    movies = (
        raw
        .withColumn("movie_id", movie_id)
        .withColumn("title", F.col("Series_Title"))
        .withColumn("released_year", to_int("Released_Year"))
        .withColumn("certificate", F.col("Certificate"))
        .withColumn("runtime_min", runtime_min)
        .withColumn("imdb_rating", to_double("IMDB_Rating"))
        .withColumn("meta_score", to_int("Meta_score"))
        .withColumn("no_of_votes", to_int("No_of_Votes"))
        .withColumn("gross", to_bigint("Gross"))
        .withColumn("director", F.col("Director"))
        .withColumn("stars", stars_txt)
        .withColumn("genres_array", genres_arr)
        .withColumn("primary_genre", F.element_at(genres_arr, 1))
        .withColumn("decade", (F.floor(F.col("released_year")/10)*10).cast(T.IntegerType()))
        .select(
            "movie_id","title","released_year","certificate","runtime_min",
            "imdb_rating","meta_score","no_of_votes","gross",
            "director","stars","primary_genre","decade","genres_array"
        )
        .dropDuplicates(["movie_id"])
    )

    movie_genres = (
        movies
        .withColumn("genre", F.explode_outer(F.col("genres_array")))
        .select("movie_id","title","genre")
        .where(F.col("genre").isNotNull() & (F.col("genre") != ""))
    )

    # Quick sanity check
    movies.select(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("imdb_rating").isNull(), 1).otherwise(0)).alias("null_ratings"),
        F.max("imdb_rating").alias("max_rating")
    ).show(truncate=False)

    movies.write.mode("overwrite").parquet(str(out_dir / "imdb_movies"))
    movie_genres.write.mode("overwrite").parquet(str(out_dir / "imdb_movie_genres"))

    print(f"✓ Wrote {out_dir}/imdb_movies and {out_dir}/imdb_movie_genres")
    spark.stop()

if __name__ == "__main__":
    main()
