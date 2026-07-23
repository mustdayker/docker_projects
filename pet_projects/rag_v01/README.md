# RAG


## Шаг 0.1. Установка Ollama на Windows

### Что делаем
Скачиваем и устанавливаем Ollama — это твой локальный движок для LLM. Он управляет моделями, загрузкой в VRAM, API-сервером.

### Как делаем

1. Идём на `ollama.com/download` и скачиваем инсталлятор для Windows.
2. Запускаем .exe — установка стандартная, Ollama ставится как служба Windows.
3. После установки Ollama автоматически запускает API-сервер на `http://localhost:11434`

### Проверка

Открываем PowerShell / CMD и выполняем:

```powershell
ollama --version
```

Должно вывести версию, например: `ollama version 0.6.x`

⚠️ Важно: Ollama по умолчанию загружает модели в `C:\Users\<твой_юзер>\.ollama\models`

Если диск C маленький — можно перенести:

```powershell
[System.Environment]::SetEnvironmentVariable('OLLAMA_MODELS', 'D:\ollama-models', 'User')
```
И перезапустить Ollama.


## Шаг 0.2. Загрузка первых моделей
### Что делаем
Скачиваем LLM-модель для генерации текста и embeddings-модель для векторизации.

### Как делаем

В PowerShell / CMD:
```powershell
# Основная LLM — 8B параметров, ~5GB VRAM
ollama pull llama3.3:8b

# Модель для эмбеддингов — лёгкая, ~300MB
ollama pull nomic-embed-text

# Альтернатива для эмбеддингов (лучше качество, ~700MB)
ollama pull mxbai-embed-large
```

### Проверка
```powershell
ollama list
```
Должно показать обе модели со статусом.
Пробный запрос:
```powershell
ollama run llama3.3:8b
```
В интерактивном режиме задай вопрос, например: Расскажи, что такое RAG?
Выход: `/bye`


## Шаг 0.3. Проверка GPU-ускорения

### Что делаем
Убеждаемся, что Ollama использует твою RTX 5060 Ti, а не CPU.

### Как делаем
```powershell
ollama ps
```

Должно показать:
```plain
NAME            ID              SIZE      PROCESSOR    UNTIL
llama3.3:8b     ...             5.0 GB    100% GPU     ...
```
Если GPU не используется — проверь драйверы NVIDIA (должен быть установлен CUDA Toolkit или хотя бы драйвер с поддержкой CUDA).



## Шаг 0.5. Создание таблицы для векторов
### Что делаем

Создаём таблицу, которая будет хранить наши чанки (фрагменты текста) и их векторные представления.

### Как делаем

В psql (внутри контейнера):

```sql
-- Создаём таблицу для документов
CREATE TABLE IF NOT EXISTS documents (
    id SERIAL PRIMARY KEY,
    source TEXT,                    -- откуда пришёл документ (имя файла, URL)
    content TEXT,                   -- текстовый фрагмент (чанк)
    embedding VECTOR(768),          -- вектор размерности 768 (для nomic-embed-text)
    metadata JSONB,                 -- дополнительные данные
    created_at TIMESTAMP DEFAULT NOW()
);

-- Создаём индекс для быстрого поиска по сходству
CREATE INDEX ON documents USING hnsw (embedding vector_cosine_ops);
```
Размерность 768 — для модели nomic-embed-text. Если будешь использовать mxbai-embed-large — размерность 1024.


## Шаг 0.6. Установка Python-библиотек в Jupyter
### Что делаем

Ставим библиотеки, которые понадобятся для сборки RAG-пайплайна.
### Как делаем

В Jupyter Notebook или терминале внутри контейнера Jupyter:

```bash
pip install ollama psycopg2-binary pgvector langchain langchain-community sentence-transformers
```

### Что это за библиотеки

| Библиотека            | Зачем                                              |
| --------------------- | -------------------------------------------------- |
| `ollama`              | Python-клиент для общения с Ollama API             |
| `psycopg2-binary`     | Драйвер для PostgreSQL                             |
| `pgvector`            | Python-обёртка для работы с векторами в PostgreSQL |
| `langchain`           | Фреймворк для сборки RAG-цепочек                   |
| `langchain-community` | Комьюнити-интеграции (Ollama, pgvector и др.)      |


## Шаг 0.7. Проверка связности всей системы
### Что делаем

Пишем тестовый скрипт в Jupyter, который проверяет: Ollama отвечает, PostgreSQL доступен, эмбеддинги генерируются, векторы пишутся в БД.

### Как делаем

Создаём новый ноутбук и выполняем:
```Python
import ollama
import psycopg2
from pgvector.psycopg2 import register_vector

# --- 1. Проверка Ollama ---
response = ollama.chat(model='llama3.3:8b', messages=[
    {'role': 'user', 'content': 'Привет! Работаешь?'}
])
print("Ollama ответил:", response['message']['content'][:100])

# --- 2. Проверка эмбеддингов ---
embed_response = ollama.embeddings(model='nomic-embed-text', prompt='Тестовый текст')
embedding = embed_response['embedding']
print(f"Эмбеддинг сгенерирован, размерность: {len(embedding)}")

# --- 3. Подключение к PostgreSQL ---
conn = psycopg2.connect(
    host="host.docker.internal",  # если Jupyter в Docker, а PostgreSQL на хосте
    # или host="postgres-rag" если оба в одной Docker-сети
    port=5433,
    database="rag_db",
    user="rag_user",
    password="rag_pass"
)
register_vector(conn)

# --- 4. Запись тестового вектора ---
cur = conn.cursor()
cur.execute(
    "INSERT INTO documents (source, content, embedding) VALUES (%s, %s, %s)",
    ("test", "Это тестовый документ", embedding)
)
conn.commit()

# --- 5. Поиск по сходству ---
cur.execute("""
    SELECT content, embedding <=> %s::vector AS distance
    FROM documents
    ORDER BY embedding <=> %s::vector
    LIMIT 1
""", (embedding, embedding))
result = cur.fetchone()
print(f"Найдено: {result[0]}, расстояние: {result[1]}")

cur.close()
conn.close()
print("\n✅ Все системы работают!")
```


