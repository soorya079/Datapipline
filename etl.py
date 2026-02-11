# etl.py
"""
A small, idempotent ETL pipeline for MovieLens + OMDb using SQLite.

Usage:
  python etl.py \
    --movielens_dir ./ml-latest-small \
    --db_url sqlite:///movies.db \
    --omdb_api_key YOUR_KEY

Env vars also supported:
  MOVIELENS_DIR, DB_URL, OMDB_API_KEY
"""

from __future__ import annotations

import argparse
import os
import re
import time
import json
from datetime import datetime
from typing import Optional, Tuple, Any, List

import pandas as pd
import requests
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

TITLE_YEAR_RE = re.compile(r"^(?P<title>.+?)\s*\((?P<year>\d{4})\)\s*$")


def parse_title_year(raw_title: Any) -> Tuple[str, Optional[int]]:
    """Parse 'Title (YYYY)' into ('Title', 1995)."""
    s = "" if raw_title is None else str(raw_title)
    m = TITLE_YEAR_RE.match(s.strip())
    if m:
        return m.group("title"), int(m.group("year"))
    return s.strip(), None


def decade_from_year(year: Optional[int]) -> Optional[str]:
    if year is None or pd.isna(year):
        return None
    y = int(year)
    return f"{y - (y % 10)}s"


def to_int_or_none(s: Optional[str]) -> Optional[int]:
    if s is None:
        return None
    try:
        return int(s)
    except Exception:
        return None


def parse_box_office(box_office: Optional[str]) -> Optional[int]:
    # OMDb returns "$123,456,789". Convert to int dollars.
    if not box_office or box_office in ("N/A", ""):
        return None
    try:
        return int(box_office.replace("$", "").replace(",", "").strip())
    except Exception:
        return None


def parse_runtime(runtime_str: Optional[str]) -> Optional[int]:
    # e.g., "121 min"
    if not runtime_str or runtime_str == "N/A":
        return None
    m = re.search(r"(\d+)", runtime_str)
    return int(m.group(1)) if m else None


def safe_get(d: dict[str, Any], key: str) -> Optional[str]:
    v = d.get(key)
    if v in (None, "N/A", ""):
        return None
    return str(v)


def ensure_tables(engine: Engine) -> None:
    """Create tables/triggers from schema.sql safely (supports SQLite triggers)."""
    here = os.path.dirname(os.path.abspath(__file__))
    schema_path = os.path.join(here, "schema.sql")
    with open(schema_path, "r", encoding="utf-8") as f:
        schema_sql = f.read()

    if engine.dialect.name == "sqlite":
        # Use SQLite's executescript so BEGIN...END trigger blocks work.
        with engine.begin() as conn:
            raw_conn = conn.connection  # DBAPI connection
            raw_conn.executescript(schema_sql)
    else:
        # For other DBs try executing the whole script, then fall back to splitting.
        try:
            with engine.begin() as conn:
                conn.execute(text(schema_sql))
        except Exception:
            stmts = [s.strip() for s in schema_sql.split(";") if s.strip()]
            with engine.begin() as conn:
                for s in stmts:
                    conn.execute(text(s))


def upsert_movies_genres(engine: Engine, movies_df: pd.DataFrame) -> None:
    # movies_df must have: movieId, title, year, decade, genres_list
    if movies_df is None or movies_df.empty:
        return

    with engine.begin() as conn:
        # Insert movies
        conn.execute(
            text(
                """
                INSERT OR IGNORE INTO movies (movie_id, title, year, decade)
                VALUES (:movie_id, :title, :year, :decade)
                """
            ),
            [
                dict(
                    movie_id=int(row["movieId"]),
                    title=str(row["title"]),
                    year=(int(row["year"]) if pd.notna(row["year"]) else None),
                    decade=(str(row["decade"]) if pd.notna(row["decade"]) else None),
                )
                for _, row in movies_df.iterrows()
            ],
        )

        # Upsert (update changed values)
        conn.execute(
            text(
                """
                INSERT INTO movies (movie_id, title, year, decade)
                VALUES (:movie_id, :title, :year, :decade)
                ON CONFLICT(movie_id) DO UPDATE SET
                  title=excluded.title,
                  year=excluded.year,
                  decade=excluded.decade;
                """
            ),
            [
                dict(
                    movie_id=int(row["movieId"]),
                    title=str(row["title"]),
                    year=(int(row["year"]) if pd.notna(row["year"]) else None),
                    decade=(str(row["decade"]) if pd.notna(row["decade"]) else None),
                )
                for _, row in movies_df.iterrows()
            ],
        )

        # Insert genres
        all_genres = sorted(
            {
                g
                for gs in movies_df["genres_list"]
                for g in (gs if isinstance(gs, list) else [])
                if g and str(g).lower() != "(no genres listed)"
            }
        )
        if all_genres:
            conn.execute(
                text("INSERT OR IGNORE INTO genres (genre) VALUES (:genre)"),
                [dict(genre=str(g)) for g in all_genres],
            )

        # Link movie_genres
        pairs: List[dict[str, Any]] = []
        for _, row in movies_df.iterrows():
            mid = int(row["movieId"])
            genre_list = row["genres_list"] if isinstance(row["genres_list"], list) else []
            for g in genre_list:
                if g and str(g).lower() != "(no genres listed)":
                    pairs.append(dict(movie_id=mid, genre=str(g)))
        if pairs:
            conn.execute(
                text(
                    "INSERT OR IGNORE INTO movie_genres (movie_id, genre) VALUES (:movie_id, :genre)"
                ),
                pairs,
            )


def upsert_users_ratings(engine: Engine, ratings_df: pd.DataFrame) -> None:
    if ratings_df is None or ratings_df.empty:
        return

    with engine.begin() as conn:
        # Users
        users = sorted(set(int(u) for u in ratings_df["userId"].unique()))
        if users:
            conn.execute(
                text("INSERT OR IGNORE INTO users (user_id) VALUES (:user_id)"),
                [dict(user_id=u) for u in users],
            )

        # Ratings (idempotent via composite PK)
        conn.execute(
            text(
                """
                INSERT OR IGNORE INTO ratings (user_id, movie_id, rating, rating_ts)
                VALUES (:user_id, :movie_id, :rating, :ts)
                """
            ),
            [
                dict(
                    user_id=int(r["userId"]),
                    movie_id=int(r["movieId"]),
                    rating=float(r["rating"]),
                    ts=int(r["timestamp"]),
                )
                for _, r in ratings_df.iterrows()
            ],
        )


def fetch_omdb_for_movie(
    title: str, year: Optional[int], api_key: str, session: requests.Session
) -> Optional[dict[str, Any]]:
    params = {"apikey": api_key, "t": title, "type": "movie"}
    if year:
        params["y"] = str(year)
    resp = session.get("http://www.omdbapi.com/", params=params, timeout=20)
    if resp.status_code != 200:
        return None
    data = resp.json()
    if not data or data.get("Response") != "True":
        return None
    return data  # type: ignore[return-value]


def enrich_with_omdb(
    engine: Engine, movies_df: pd.DataFrame, api_key: Optional[str], rate_limit_s: float = 0.2
) -> None:
    if not api_key:
        print("OMDb API key not provided. Skipping enrichment.")
        return
    if movies_df is None or movies_df.empty:
        print("No movies to enrich.")
        return

    with engine.begin() as conn:
        have = {row[0] for row in conn.execute(text("SELECT movie_id FROM omdb")).fetchall()}

    todo = [
        (
            int(row["movieId"]),
            str(row["title"]),
            int(row["year"]) if pd.notna(row["year"]) else None,
        )
        for _, row in movies_df.iterrows()
        if int(row["movieId"]) not in have
    ]
    if not todo:
        print("OMDb enrichment: nothing to do.")
        return

    sess = requests.Session()
    inserted = 0
    for movie_id, title, year in todo:
        try:
            payload = fetch_omdb_for_movie(title, year, api_key, sess)
            if payload is None and year is not None:
                payload = fetch_omdb_for_movie(title, None, api_key, sess)
            if payload is None:
                time.sleep(rate_limit_s)
                continue

            imdb_id = safe_get(payload, "imdbID")
            director = safe_get(payload, "Director")
            plot = safe_get(payload, "Plot")
            box_office = parse_box_office(safe_get(payload, "BoxOffice"))
            rated = safe_get(payload, "Rated")
            runtime_minutes = parse_runtime(safe_get(payload, "Runtime"))
            language = safe_get(payload, "Language")
            country = safe_get(payload, "Country")
            released_str = safe_get(payload, "Released")
            released_iso = None
            if released_str:
                try:
                    released_iso = datetime.strptime(released_str, "%d %b %Y").date().isoformat()
                except Exception:
                    released_iso = None
            metascore = to_int_or_none(safe_get(payload, "Metascore"))
            imdb_rating = None
            try:
                ir = safe_get(payload, "imdbRating")
                imdb_rating = float(ir) if ir else None
            except Exception:
                imdb_rating = None
            imdb_votes = None
            try:
                iv = safe_get(payload, "imdbVotes")
                imdb_votes = int(iv.replace(",", "")) if iv else None
            except Exception:
                imdb_votes = None

            raw_json = json.dumps(payload)

            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT OR REPLACE INTO omdb
                        (movie_id, imdb_id, director, plot, box_office, rated, runtime_minutes,
                         language, country, released, metascore, imdb_rating, imdb_votes, raw_json)
                        VALUES
                        (:movie_id, :imdb_id, :director, :plot, :box_office, :rated, :runtime_minutes,
                         :language, :country, :released, :metascore, :imdb_rating, :imdb_votes, :raw_json)
                        """
                    ),
                    dict(
                        movie_id=movie_id,
                        imdb_id=imdb_id,
                        director=director,
                        plot=plot,
                        box_office=box_office,
                        rated=rated,
                        runtime_minutes=runtime_minutes,
                        language=language,
                        country=country,
                        released=released_iso,
                        metascore=metascore,
                        imdb_rating=imdb_rating,
                        imdb_votes=imdb_votes,
                        raw_json=raw_json,
                    ),
                )
            inserted += 1
            time.sleep(rate_limit_s)
        except requests.exceptions.RequestException as e:
            print(f"HTTP error for '{title}': {e}")
            time.sleep(1.0)
        except Exception as e:
            print(f"Unexpected error for '{title}': {e}")
            time.sleep(rate_limit_s)
    print(f"OMDb enrichment inserted/updated rows: {inserted}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--movielens_dir",
        default=os.environ.get("MOVIELENS_DIR", "./ml-latest-small"),
        help="Path to MovieLens 'ml-latest-small' folder containing movies.csv and ratings.csv",
    )
    parser.add_argument(
        "--db_url",
        default=os.environ.get("DB_URL", "sqlite:///movies.db"),
        help="SQLAlchemy DB URL (default: sqlite:///movies.db)",
    )
    parser.add_argument(
        "--omdb_api_key",
        default=os.environ.get("OMDB_API_KEY"),
        help="OMDb API key (set to enrich additional details)",
    )
    args = parser.parse_args()

    engine = create_engine(args.db_url, future=True)

    # Ensure tables
    ensure_tables(engine)

    # Load CSVs
    movies_path = os.path.join(args.movielens_dir, "movies.csv")
    ratings_path = os.path.join(args.movielens_dir, "ratings.csv")
    if not (os.path.exists(movies_path) and os.path.exists(ratings_path)):
        raise FileNotFoundError(
            f"Could not find movies.csv/ratings.csv under {args.movielens_dir}. "
            "Download from https://grouplens.org/datasets/movielens/latest/"
        )

    movies = pd.read_csv(movies_path)
    ratings = pd.read_csv(ratings_path)

    # Transform movies: parse title/year, derive decade, split genres
    parsed = movies["title"].apply(parse_title_year).apply(pd.Series)
    parsed.columns = ["title_clean", "year"]
    movies["title_clean"] = parsed["title_clean"]
    movies["year"] = parsed["year"].astype("Int64")
    movies["decade"] = movies["year"].apply(decade_from_year)
    movies["genres_list"] = movies["genres"].fillna("").apply(
        lambda s: [g.strip() for g in str(s).split("|")] if s else []
    )

    # Build a tidy frame with a SINGLE clean 'title' column (avoid duplicate name issues)
    movies_tidy = movies.copy()
    movies_tidy["title"] = movies_tidy["title_clean"]
    movies_tidy = movies_tidy[["movieId", "title", "year", "decade", "genres_list"]].copy()

    # Load base entities
    upsert_movies_genres(engine, movies_tidy)
    upsert_users_ratings(engine, ratings)

    # OMDb enrichment (optional if no API key)
    enrich_with_omdb(engine, movies_tidy, args.omdb_api_key)

    print("ETL completed successfully.")


if __name__ == "__main__":
    main()
