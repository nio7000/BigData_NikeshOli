import os
from flask import Flask, render_template, jsonify
from sqlalchemy import create_engine, text

# -----------------------------
# Config
# -----------------------------
POSTGRES_HOST = os.getenv("PGHOST", "127.0.0.1")
POSTGRES_DB   = os.getenv("PGDATABASE", "imdb")
POSTGRES_USER = os.getenv("PGUSER", "admin")
POSTGRES_PW   = os.getenv("PGPASSWORD", "admin")
POSTGRES_PORT = int(os.getenv("PGPORT", "5432"))

SUPERSET_URL  = os.getenv(
    "SUPERSET_DASH_URL",
    "http://localhost:8088/superset/dashboard/imdb-overview/?standalone=2",
)

DATABASE_URL = f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PW}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

engine = create_engine(DATABASE_URL, pool_pre_ping=True, future=True)

def create_app() -> Flask:
    app = Flask(__name__)

    # Optional: simple headers so iframe works cleanly in dev
    @app.after_request
    def add_headers(resp):
        # Let the page be framed (your Superset already disables Talisman in dev)
        resp.headers["X-Frame-Options"] = "ALLOWALL"
        # Minimal CSP so the iframe is allowed (dev-friendly)
        resp.headers["Content-Security-Policy"] = "frame-ancestors * 'self'"
        return resp

    # -----------------------------
    # Routes
    # -----------------------------
    @app.route("/")
    def home():
        # KPI query for top cards
        with engine.connect() as conn:
            movies = conn.execute(text("SELECT COUNT(*) FROM imdb_movies")).scalar()
            genres = conn.execute(text("SELECT COUNT(*) FROM imdb_movie_genres")).scalar()
        return render_template("index.html", superset_url=SUPERSET_URL, movies=movies, genres=genres)

    @app.route("/preview")
    def preview():
        # Small sample to show the data backing the dashboard
        sql = """
        SELECT title, released_year, primary_genre, imdb_rating, runtime_min
        FROM imdb_movies
        ORDER BY imdb_rating DESC NULLS LAST, no_of_votes DESC NULLS LAST
        LIMIT 20;
        """
        with engine.connect() as conn:
            rows = conn.execute(text(sql)).mappings().all()
        return render_template("preview.html", rows=rows)

    @app.route("/about")
    def about():
        return render_template("about.html")

    # --- lightweight JSON for health/metrics ---
    @app.route("/api/health")
    def health():
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return jsonify(status="ok")
        except Exception as e:
            return jsonify(status="error", message=str(e)), 500

    @app.route("/api/stats")
    def stats():
        with engine.connect() as conn:
            movies = conn.execute(text("SELECT COUNT(*) FROM imdb_movies")).scalar()
            genres = conn.execute(text("SELECT COUNT(*) FROM imdb_movie_genres")).scalar()
            top_gen = conn.execute(text("""
                SELECT genre, COUNT(*) AS n
                FROM imdb_movie_genres
                GROUP BY genre
                ORDER BY n DESC
                LIMIT 5
            """)).mappings().all()
        return jsonify(
            movies=movies,
            movie_genres=genres,
            top_genres=top_gen,
        )

    return app


if __name__ == "__main__":
    port = int(os.getenv("PORT", "3000"))
    app = create_app()
    app.run(host="0.0.0.0", port=port, debug=True)
