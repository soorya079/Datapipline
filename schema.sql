-- SQLite schema for the Movie Data Pipeline

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS movies (
  movie_id INTEGER PRIMARY KEY,        
  title TEXT NOT NULL,
  year INTEGER,
  decade TEXT,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TRIGGER IF NOT EXISTS movies_set_updated_at
AFTER UPDATE ON movies
BEGIN
  UPDATE movies SET updated_at = CURRENT_TIMESTAMP WHERE movie_id = NEW.movie_id;
END;

CREATE TABLE IF NOT EXISTS genres (
  genre TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS movie_genres (
  movie_id INTEGER NOT NULL,
  genre TEXT NOT NULL,
  PRIMARY KEY (movie_id, genre),
  FOREIGN KEY (movie_id) REFERENCES movies(movie_id) ON DELETE CASCADE,
  FOREIGN KEY (genre) REFERENCES genres(genre) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS users (
  user_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS ratings (
  user_id INTEGER NOT NULL,
  movie_id INTEGER NOT NULL,
  rating REAL NOT NULL,
  rating_ts INTEGER NOT NULL, 
  PRIMARY KEY (user_id, movie_id, rating_ts),
  FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
  FOREIGN KEY (movie_id) REFERENCES movies(movie_id) ON DELETE CASCADE
);

-- OMDb enrichment is kept in a separate table to keep the base MovieLens
-- data clean and to allow re-enrichment without touching the base rows.
CREATE TABLE IF NOT EXISTS omdb (
  movie_id INTEGER PRIMARY KEY,
  imdb_id TEXT,
  director TEXT,
  plot TEXT,
  box_office INTEGER,
  rated TEXT,
  runtime_minutes INTEGER,
  language TEXT,
  country TEXT,
  released DATE,
  metascore INTEGER,
  imdb_rating REAL,
  imdb_votes INTEGER,
  raw_json TEXT,
  FOREIGN KEY (movie_id) REFERENCES movies(movie_id) ON DELETE CASCADE
);