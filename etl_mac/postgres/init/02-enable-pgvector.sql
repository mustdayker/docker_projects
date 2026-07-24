-- ./postgres/init/02-enable-pgvector.sql

-- Включаем расширение pgvector в базе данных vector_db
\c vector_db
CREATE EXTENSION IF NOT EXISTS vector;

-- Опционально: создаём тестовую таблицу для проверки
CREATE TABLE IF NOT EXISTS test_vectors (
    id SERIAL PRIMARY KEY,
    embedding vector(1536),
    metadata JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Создаём индекс HNSW для быстрого поиска (опционально)
-- CREATE INDEX idx_test_vectors_embedding ON test_vectors USING hnsw (embedding vector_cosine_ops);

-- Комментарий для документации
COMMENT ON TABLE test_vectors IS 'Тестовая таблица для векторов pgvector';