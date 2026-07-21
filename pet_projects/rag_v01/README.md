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
