SELECT
    author_id::TEXT AS "Автор",
    avg_body_length AS "Средняя длина, символов"
FROM mart.author_activity
[[WHERE author_id = {{author_id}}]]
ORDER BY author_id;
