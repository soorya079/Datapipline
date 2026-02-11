# Simple Movie Data Pipeline (MovieLens + OMDb)

A compact, idempotent ETL that loads MovieLens **ml-latest-small** (`movies.csv`, `ratings.csv`) into a relational schema (SQLite by default), enriches movies with **OMDb** metadata (Director, Plot, Box Office, etc.), and answers common analytical questions with SQL.

---

## Repo Structure

```
etl.py
schema.sql
queries.sql
README.md
```

---

## Quickstart

1) **Download the data** (MovieLens _ml-latest-small_):  
   https://grouplens.org/datasets/movielens/latest/  
   Unzip it somewhere, e.g. `./ml-latest-small`.

2) **(Optional) Get an OMDb API key:**  
   https://www.omdbapi.com/ — it's free to register. Enrichment is skipped if no key is provided.

3) **Create a virtual environment & install deps**
```bash
python -m venv .venv && source .venv\Scripts\activate
  # Windows: .venv\Scripts\activate
pip install pandas SQLAlchemy requests
```

4) **Run the ETL**
```bash
python etl.py   --movielens_dir ./ml-latest-small   --db_url sqlite:///movies.db   --omdb_api_key YOUR_OMDB_KEY
```
You can also supply values via environment variables: `MOVIELENS_DIR`, `DB_URL`, `OMDB_API_KEY`.

This will create (or update) `movies.db` with the schema in `schema.sql`, load the MovieLens data, and (optionally) enrich using OMDb. Re-running is safe and idempotent.

5) **Run the analytical queries**
Using the SQLite CLI:
```bash
sqlite3 movies.db < queries.sql
```
Or copy/paste individual queries into your SQL client.

---

## Data Model

- **movies**: canonical MovieLens movie rows; parsed `year` from title and a derived `decade` feature.  
- **genres** & **movie_genres**: 3NF for many-to-many movie ⇄ genre.  
- **users**: distinct MovieLens users.  
- **ratings**: all ratings with original epoch timestamp; composite PK `(user_id, movie_id, rating_ts)` ensures idempotent loads.  
- **omdb**: enrichment table keyed 1:1 by `movie_id` with fields like `director`, `box_office`, `runtime_minutes`, plus `raw_json` for auditing.

**Why separate `omdb`?** Keeps the open dataset pristine, lets you re-enrich/refresh without rewriting base tables, and avoids null-heavy columns on `movies`.

---

## Idempotency & Error Handling

- **Idempotent inserts** using primary keys and `INSERT OR IGNORE`/`ON CONFLICT DO UPDATE`.
- **OMDb calls**: retried lightly; the job only fetches rows not already present in `omdb`. If a title+year miss, it retries without the year as a fallback. Failures simply skip (and can be picked up on the next run).
- **Parsing**: titles like `"Toy Story (1995)"` are split into `title="Toy Story"`, `year=1995`. Box office strings like `"$100,000,000"` are converted to integers; unknowns become `NULL`.

---

## Assumptions & Choices

- **SQLite** to keep setup trivial. You can swap to Postgres/MySQL via `--db_url` (SQLAlchemy URL) if you prefer.
- **Year parsing** assumes MovieLens' standard `Title (YYYY)` format; missing/odd titles will have `year=NULL`.
- **Genre** value `"(no genres listed)"` is ignored for analytics.
- **A tiny sample size guard** `HAVING COUNT(*) >= 10` in the genre ranking query to avoid noise. Adjust as needed.

---

## Scaling Ideas

- Batch OMDb with a persistent HTTP session + exponential backoff; split the job by decades; run in Airflow/Prefect.
- Add a small **request cache** (e.g., sqlite-backed) with TTL for OMDb.
- Move to **warehouse** storage (BigQuery/Redshift) and use **dbt** for transformations.
- Add **tests** for the parsing utilities and a **CI** job to lint/type-check (ruff/mypy).

---

## Presenting This Work

- Walk through `schema.sql` first (entities/relationships).
- Then `etl.py`: extract (CSV) → transform (title/year, decade, genres) → load → enrich (OMDb).
- Finally `queries.sql` to answer the 4 prompts and discuss extensions (per-genre trendlines, decade heatmaps, director performance).