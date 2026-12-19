SELECT SUM(post_count) AS "Количество публикаций"
FROM mart.author_activity
[[WHERE author_id = {{author_id}}]];
