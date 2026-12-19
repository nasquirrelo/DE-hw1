BEGIN;

CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.author_activity (
    author_id INTEGER PRIMARY KEY,
    post_count BIGINT NOT NULL,
    title_chars_total BIGINT NOT NULL,
    body_chars_total BIGINT NOT NULL,
    avg_title_length NUMERIC(12, 2) NOT NULL,
    avg_body_length NUMERIC(12, 2) NOT NULL
);

TRUNCATE TABLE mart.author_activity;

INSERT INTO mart.author_activity (
    author_id,
    post_count,
    title_chars_total,
    body_chars_total,
    avg_title_length,
    avg_body_length
)
SELECT
    user_id,
    COUNT(*),
    SUM(CHAR_LENGTH(title)),
    SUM(CHAR_LENGTH(body)),
    ROUND(AVG(CHAR_LENGTH(title)), 2),
    ROUND(AVG(CHAR_LENGTH(body)), 2)
FROM ods.posts
GROUP BY user_id;

COMMIT;
