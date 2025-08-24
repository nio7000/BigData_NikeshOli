# Load/load.py
import sys
import argparse
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession


# -----------------------------
# DDL (tables + helpful indexes)
# -----------------------------
DDL = [
    """
    CREATE TABLE IF NOT EXISTS imdb_movies(
      movie_id TEXT PRIMARY KEY,
      title TEXT,
      released_year INT,
      certificate TEXT,
      runtime_min INT,
      imdb_rating DOUBLE PRECISION,
      meta_score INT,
      no_of_votes INT,
      gross BIGINT,
      director TEXT,
      stars TEXT,
      primary_genre TEXT,
      decade INT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS imdb_movie_genres(
      movie_id TEXT REFERENCES imdb_movies(movie_id) ON DELETE CASCADE,
      title TEXT,
      genre TEXT,
      PRIMARY KEY (movie_id, genre)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_imdb_movie_genres_genre ON imdb_movie_genres(genre);",
    "CREATE INDEX IF NOT EXISTS idx_imdb_movies_decade ON imdb_movies(decade);",
]


def spark_session(app_name: str = "imdb-etl-load") -> SparkSession:
    """Create a SparkSession with the Postgres JDBC driver preloaded."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )


def ensure_tables(conn) -> None:
    """Create tables and indexes if they do not exist."""
    with conn.cursor() as cur:
        for stmt in DDL:
            cur.execute(stmt)
    conn.commit()


def reset_tables(conn) -> None:
    """
    Clear both tables in a single SQL so FK constraints never block.
    Also resets any sequences (defensive; none used here).
    """
    with conn.cursor() as cur:
        cur.execute("TRUNCATE imdb_movie_genres, imdb_movies RESTART IDENTITY CASCADE;")
    conn.commit()


def load_parquet_to_table(
    spark: SparkSession,
    base_dir: Path,
    subdir: str,
    jdbc_url: str,
    user: str,
    password: str,
    table: str,
) -> None:
    """Load a parquet directory into a Postgres table via JDBC (append mode)."""
    src_path = str((base_dir / subdir).resolve())
    print(f"→ Reading parquet: {src_path}")
    df = spark.read.parquet(src_path)

    # Project to the exact columns each table expects (prevents stray cols)
    if table == "imdb_movies":
        expected_cols = [
            "movie_id", "title", "released_year", "certificate", "runtime_min",
            "imdb_rating", "meta_score", "no_of_votes", "gross",
            "director", "stars", "primary_genre", "decade"
        ]
        df = df.select(*[c for c in expected_cols if c in df.columns])

    elif table == "imdb_movie_genres":
        expected_cols = ["movie_id", "title", "genre"]
        df = df.select(*[c for c in expected_cols if c in df.columns])

    (df.write
       .format("jdbc")
       .option("url", jdbc_url)
       .option("dbtable", table)
       .option("user", user)
       .option("password", password)
       .option("driver", "org.postgresql.Driver")
       .mode("append")   # avoid Spark's per-table truncate path
       .save())

    print(f"✓ Loaded {table}")


def parse_args(argv) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Load processed IMDb parquet to PostgreSQL")
    p.add_argument("host", help="PostgreSQL host")
    p.add_argument("dbname", help="Database name")
    p.add_argument("user", help="Database user")
    p.add_argument("password", help="Database password")
    p.add_argument("port", nargs="?", default="5432", help="PostgreSQL port (default 5432)")
    p.add_argument(
        "--processed-dir",
        default=None,
        help="Path to Processed dir (default: <project_root>/Processed)",
    )
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv or sys.argv[1:])

    ROOT = Path(__file__).resolve().parents[1]  # …/S_ETL
    processed_dir = Path(args.processed_dir) if args.processed_dir else (ROOT / "Processed")
    jdbc_url = f"jdbc:postgresql://{args.host}:{args.port}/{args.dbname}"

    print("→ Ensuring tables/indexes…")
    conn = psycopg2.connect(
        host=args.host, port=args.port, dbname=args.dbname,
        user=args.user, password=args.password
    )
    ensure_tables(conn)
    reset_tables(conn)   # clear both tables safely before every load
    conn.close()
    print("✓ Tables ensured and emptied")

    spark = spark_session()
    try:
        # Load order: parent (movies) first, then child (genres)
        load_parquet_to_table(
            spark, processed_dir, "stage1/imdb_movies",
            jdbc_url, args.user, args.password, "imdb_movies"
        )
        load_parquet_to_table(
            spark, processed_dir, "stage1/imdb_movie_genres",
            jdbc_url, args.user, args.password, "imdb_movie_genres"
        )
    finally:
        spark.stop()

    print("✓ IMDb load complete")


if __name__ == "__main__":
    main()
