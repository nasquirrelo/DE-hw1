SELECT
    author_id AS "Автор",
    post_count AS "Публикаций",
    body_chars_total AS "Всего символов в текстах",
    avg_title_length AS "Средняя длина заголовка"
FROM mart.author_activity
[[WHERE author_id = {{author_id}}]]
ORDER BY author_id;
