DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM mart.author_activity
    ) OR EXISTS (
        SELECT 1
        FROM mart.author_activity
        WHERE author_id IS NULL
           OR post_count IS NULL
           OR post_count <= 0
           OR title_chars_total IS NULL
           OR body_chars_total IS NULL
           OR avg_title_length IS NULL
           OR avg_body_length IS NULL
    ) OR (
        SELECT COUNT(*) <> COUNT(DISTINCT author_id)
        FROM mart.author_activity
    ) THEN
        RAISE EXCEPTION 'Structure check failed';
    END IF;

    RAISE NOTICE 'Structure check passed';

    IF (
        SELECT SUM(post_count)
        FROM mart.author_activity
    ) IS DISTINCT FROM (
        SELECT COUNT(*)
        FROM ods.posts
    ) THEN
        RAISE EXCEPTION 'Post count check failed';
    END IF;

    RAISE NOTICE 'Post count check passed';

    IF (
        SELECT SUM(body_chars_total)
        FROM mart.author_activity
    ) IS DISTINCT FROM (
        SELECT SUM(CHAR_LENGTH(body))
        FROM ods.posts
    ) THEN
        RAISE EXCEPTION 'Body length check failed';
    END IF;

    RAISE NOTICE 'Body length check passed';
END $$;

SELECT *
FROM mart.author_activity
ORDER BY author_id;

SELECT
    COUNT(*) AS author_count,
    SUM(post_count) AS total_posts,
    SUM(body_chars_total) AS total_body_chars
FROM mart.author_activity;
