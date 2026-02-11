 -- 1. Which movie has the highest average rating?
SELECT
  m.title,
  ROUND(AVG(r.rating), 3) AS avg_rating,
  COUNT(*) AS num_ratings
FROM ratings r
JOIN movies m ON m.movie_id = r.movie_id
GROUP BY m.movie_id
ORDER BY avg_rating DESC, num_ratings DESC, m.title ASC
LIMIT 1;

-- 2. What are the top 5 movie genres that have the highest average rating?
SELECT
  g.genre,
  ROUND(AVG(r.rating), 3) AS avg_rating,
  COUNT(*) AS num_ratings
FROM ratings r
JOIN movie_genres mg ON mg.movie_id = r.movie_id
JOIN genres g ON g.genre = mg.genre
GROUP BY g.genre
HAVING COUNT(*) >= 10  -- small safeguard to avoid tiny-sample noise
ORDER BY avg_rating DESC, num_ratings DESC
LIMIT 5;

-- 3. Who is the director with the most movies in this dataset?
SELECT
  COALESCE(o.director, 'Unknown') AS director,
  COUNT(*) AS movie_count
FROM movies m
LEFT JOIN omdb o ON o.movie_id = m.movie_id
GROUP BY COALESCE(o.director, 'Unknown')
ORDER BY movie_count DESC, director ASC
LIMIT 1;

-- 4. What is the average rating of movies released each year?
SELECT
  m.year,
  ROUND(AVG(r.rating), 3) AS avg_rating,
  COUNT(*) AS num_ratings
FROM ratings r
JOIN movies m ON m.movie_id = r.movie_id
WHERE m.year IS NOT NULL
GROUP BY m.year
ORDER BY m.year ASC;