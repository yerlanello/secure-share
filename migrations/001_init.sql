CREATE TABLE IF NOT EXISTS files (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    filename TEXT NOT NULL,
    storage_key TEXT NOT NULL,       -- ключ (путь) объекта в MinIO
    size_bytes BIGINT NOT NULL,
    content_type TEXT NOT NULL DEFAULT 'application/octet-stream',

    password_hash TEXT,              -- bcrypt-хэш, NULL если пароль не задан

    max_downloads INT NOT NULL DEFAULT 1,
    download_count INT NOT NULL DEFAULT 0,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,

    deleted BOOLEAN NOT NULL DEFAULT false  -- soft-delete флаг
);

CREATE INDEX IF NOT EXISTS idx_files_cleanup
    ON files (expires_at)
    WHERE deleted = false;