CREATE TABLE IF NOT EXISTS stg_social_comments (
    comment_id VARCHAR(100) PRIMARY KEY,
    source_platform VARCHAR(20) NOT NULL,
    source_target_id VARCHAR(50) NOT NULL,
    author_name VARCHAR(150) NOT NULL,
    rating NUMERIC(3, 1),
    comment_date DATE,
    cleaned_text TEXT NOT NULL,
    char_count INT NOT NULL,
    word_count INT NOT NULL,
    keyword_flag BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);