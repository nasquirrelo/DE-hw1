SELECT
    COUNT(*) AS post_count,
    SUM(CHAR_LENGTH(body)) AS body_chars_total,
    ROUND(AVG(CHAR_LENGTH(body)), 2) AS avg_body_length
FROM ods.posts
WHERE user_id = 4;
