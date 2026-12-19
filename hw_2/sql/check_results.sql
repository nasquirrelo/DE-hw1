SELECT
    'raw.posts' AS layer,
    COUNT(*) AS total,
    COUNT(DISTINCT (batch_id, post_id)) AS unique_keys
FROM raw.posts

UNION ALL

SELECT
    'ods.posts' AS layer,
    COUNT(*) AS total,
    COUNT(DISTINCT id) AS unique_keys
FROM ods.posts;

SELECT batch_id, row_count, processed_at
FROM etl.processed_batches
ORDER BY batch_id;
