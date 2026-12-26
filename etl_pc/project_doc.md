# Описание проекта `etl_pc`

Учебный Data Engineering / ETL-стенд на Docker Compose. Проект объединяет оркестрацию Airflow, распределённую обработку Spark, объектное хранилище MinIO, потоковую обработку Kafka, несколько баз данных, BI и мониторинг.

Документ составлен по `compose.yml`, Dockerfile, конфигурациям и исходному коду проекта. Команды ниже предназначены для выполнения из корня `etl_pc`.

## Базовый запуск

```bash
# Запуск сервисов без необязательных профилей
docker compose up -d

# Остановка сервисов
docker compose down
```

Сервисы с профилями `manual` и `setup` запускаются отдельными командами из таблицы. Параметры учётных записей и токены заданы в `compose.yml` и `Dockerfile.jupyter`. Первичная инициализация Superset описана в `readme.md`.

## Компоненты Docker Compose

| Компонент | Краткое описание | Способ запуска или подключения |
|---|---|---|
| `postgres-db` | PostgreSQL 17 с расширением pgvector. Хранит метаданные Airflow, учебные данные и векторы. Скрипты инициализации создают базы `airflow`, `learn_base`, `vector_db`. В файле также сохранён закомментированный альтернативный вариант на PostgreSQL 15. | `docker compose up -d postgres-db`. С хоста: `localhost:5432`; из контейнеров: `postgres-db:5432`. Пример: `postgresql://airflow@localhost:5432/learn_base`. |
| `postgres-exporter` | Экспортирует метрики PostgreSQL для Prometheus. | `docker compose up -d postgres-exporter`. Метрики: `http://localhost:9187/metrics`; внутри сети: `postgres-exporter:9187`. |
| `airflow-init` | Однократно инициализирует БД Airflow и создаёт администратора. Использует образ с Airflow 2.7.1 и Spark 3.5.0. | Запускается общей командой `docker compose up -d` до scheduler и webserver по зависимостям Compose. Отдельный просмотр выполнения: `docker compose up airflow-init`. |
| `airflow-scheduler` | Планирует и выполняет DAG через `LocalExecutor`; отправляет метрики в StatsD. | `docker compose up -d airflow-scheduler`. Логи: `docker compose logs -f airflow-scheduler`. |
| `airflow-webserver` | Веб-интерфейс и API Airflow; подключается к PostgreSQL и StatsD. | `docker compose up -d airflow-webserver`. UI: `http://localhost:8080`; внутри сети: `airflow-webserver:8080`. |
| `jupyter` (`jupyter-lab`) | JupyterLab на базе Spark 3.5.0 для ноутбуков, PySpark, ML и экспериментов с хранилищами. | `docker compose up -d jupyter`. UI: `http://localhost:8888`; токен задан в `Dockerfile.jupyter` и переменной `JUPYTER_TOKEN`. |
| `superset` | Apache Superset для BI и визуализации данных из PostgreSQL. | `docker compose up -d superset`. UI: `http://localhost:8088`; БД внутри сети: `postgres-db:5432`, база `learn_base`. При первом запуске выполнить инициализацию из `readme.md`. |
| `spark-master` | Master Spark 3.5.0; принимает приложения и распределяет работу между workers. Публикует Spark UI и метрики. | `docker compose up -d spark-master`. UI: `http://localhost:8085`; кластер внутри Docker: `spark://spark-master:7077`; RPC с хоста опубликован на `localhost:7077`. |
| `spark-worker-1` | Первый Spark worker: 10 ядер и 18 ГБ RAM по конфигурации Compose. | `docker compose up -d spark-worker-1`. UI: `http://localhost:8086`; внутри сети подключается к `spark://spark-master:7077`. |
| `spark-worker-2` | Второй Spark worker: 10 ядер и 18 ГБ RAM по конфигурации Compose. | `docker compose up -d spark-worker-2`. UI: `http://localhost:8087`; внутри сети подключается к `spark://spark-master:7077`. |
| `minio` | S3-совместимое объектное хранилище. Используется для слоёв `bronze` и `silver`, Parquet-файлов, справочников и примеров Iceberg. | `docker compose up -d minio`. API: `http://localhost:9000` или `minio:9000` внутри сети; консоль: `http://localhost:9001`; путь Spark: `s3a://<bucket>/<object>`. |
| `kafka` | Один брокер Apache Kafka в режиме KRaft, без ZooKeeper. Автоматическое создание топиков включено. | `docker compose up -d kafka`. Порт хоста: `localhost:9092`; клиенты внутри Docker: `kafka:9092`. В `KAFKA_ADVERTISED_LISTENERS` задан адрес `kafka:9092`. |
| `kafka-ui` | Веб-интерфейс для просмотра кластера и топиков Kafka. | `docker compose up -d kafka-ui`. UI: `http://localhost:8082`; подключение к брокеру: `kafka:9092`. |
| `kafka-producer` — профиль `manual` | Python-генератор случайных JSON-событий. Отправляет 5 сообщений в секунду в топик `user-events`. | `docker compose --profile manual up -d kafka-producer`. Логи: `docker compose logs -f kafka-producer`; остановка: `docker compose --profile manual stop kafka-producer`. |
| `clickhouse` | Колоночная СУБД ClickHouse 24.3 для аналитических запросов и примеров подключения из Spark. | `docker compose up -d clickhouse`. HTTP: `http://localhost:8123` или `clickhouse:8123`; native protocol: `localhost:9002` или `clickhouse:9000`. |
| `mongodb` | Документоориентированная СУБД MongoDB с именованными томами данных и конфигурации. | `docker compose up -d mongodb`. С хоста: `localhost:27018`; из контейнеров: `mongodb:27017`. |
| `mongo-express` | Веб-интерфейс администрирования MongoDB. | `docker compose up -d mongo-express`. UI: `http://localhost:8083`; подключается к `mongodb:27017`. |
| `redis` | Redis 7 в режиме in-memory с паролем; append-only persistence отключён в команде запуска. | `docker compose up -d redis`. С хоста: `localhost:6380`; из контейнеров: `redis:6379`. Пароль задан в `compose.yml`. |
| `redis-commander` | Веб-интерфейс для просмотра и управления Redis. | `docker compose up -d redis-commander`. UI: `http://localhost:8084`; подключается к `redis:6379`. |
| `prometheus` | Собирает метрики PostgreSQL, Airflow/StatsD, хоста, контейнеров, MinIO, Spark и собственные метрики. Хранение TSDB настроено на 200 часов. | `docker compose up -d prometheus`. UI: `http://localhost:9090`; внутри сети: `prometheus:9090`. |
| `grafana` | Визуализирует метрики Prometheus. Datasource и dashboards подключаются через provisioning. | `docker compose up -d grafana`. UI: `http://localhost:3000`; источник данных внутри сети: `http://prometheus:9090`. |
| `node-exporter` | Предоставляет Prometheus системные метрики хоста: CPU, память, диск, сеть и процессы. | `docker compose up -d node-exporter`. Метрики: `http://localhost:9100/metrics`; внутри сети: `node-exporter:9100`. |
| `statsd-exporter` | Принимает StatsD-метрики Airflow по UDP/TCP и преобразует их в формат Prometheus. | `docker compose up -d statsd-exporter`. Метрики: `http://localhost:9102/metrics`; приём StatsD: `statsd-exporter:9125` UDP/TCP. |
| `cadvisor` | Собирает метрики ресурсов Docker-контейнеров: CPU, память, сеть и I/O. | `docker compose up -d cadvisor`. UI: `http://localhost:8081`; внутри сети Prometheus обращается к `cadvisor:8080`. |
| `spark-metrics-setup` — профиль `setup` | Однократная служебная задача на Alpine для создания `metrics.properties` с Prometheus Servlet и JVM-метриками Spark. | `docker compose --profile setup up spark-metrics-setup`. Результат записывается в примонтированный `spark/conf/metrics.properties`. |
| `jmx-exporter` — закомментирован | Заготовка экспортера JMX-метрик Spark с конфигурацией `monitoring/jmx-exporter/spark-config.yaml`. | После раскомментирования блока в `compose.yml`: `docker compose up -d jmx-exporter`; задекларирован порт хоста `9091`. |
| `tabix` — закомментирован | Заготовка веб-интерфейса Tabix для ClickHouse. | После раскомментирования блока: `docker compose up -d tabix`; UI будет опубликован на `http://localhost:8089`. |
| Spark History Server — заголовок в Compose | В `compose.yml` присутствует только разделительный комментарий без описания сервиса. Event logging Spark также отключён в `spark-defaults.conf`. | Конфигурация запуска в текущем проекте не задана. |

Все сервисы объединены Docker-сетью `data-eng-net` с драйвером `bridge`. Для постоянных данных используются тома `postgres_data`, `prometheus_data`, `grafana_data`, `minio_data`, `kafka_data`, `clickhouse_data`, `clickhouse_logs`, `mongodb_data` и `mongodb_config`.

## Прикладные компоненты и скрипты

| Компонент | Краткое описание | Способ запуска или подключения |
|---|---|---|
| DAG `nyc_taxi_data_pipeline` | Основной ежемесячный NYC Taxi pipeline: проверка удалённых и локальных файлов, загрузка в MinIO `bronze`, нормализация в `silver`, очистка и обогащение, агрегация в PostgreSQL. | Открыть `http://localhost:8080`, включить и запустить DAG `nyc_taxi_data_pipeline`. Исходник: `airflow/dags/nyc_taxi_data_pipeline.py`. |
| DAG `test_cathup_v2` | Вариант NYC Taxi pipeline с `catchup=True` и `max_active_runs=1` для последовательной обработки пропущенных периодов. | Запуск через Airflow UI, DAG ID `test_cathup_v2`. Исходник: `airflow/dags/test_catchup_v2.py`. |
| DAG `hello_world` и `decorators_test` | Учебные DAG: простой `PythonOperator`, передача XCom и использование декораторов Airflow. | Запуск через Airflow UI по соответствующим DAG ID. Исходники находятся в `airflow/dags/`. |
| `airflow/tasks/nyc_taxi/nyc_download.py` | Функции получения списка NYC Taxi Parquet-файлов, сравнения с MinIO и загрузки отсутствующих файлов в bucket `bronze`. | Вызывается задачами `remote_files_task`, `local_files_task` и `download_nyc_taxi_data` в NYC Taxi DAG. |
| `airflow/tasks/external_task.py` | Вспомогательные функции получения времени и преобразования текста для учебного DAG. | Импортируется в `decorators_test.py` и выполняется через `PythonOperator`. |
| `airflow/module/connectors.py` | Функции чтения PostgreSQL в Pandas DataFrame и выполнения DDL через SQLAlchemy/psycopg2. | Импортируется в Python-код Airflow или Jupyter. Подключение по умолчанию: `postgres-db:5432/learn_base`. |
| `nyc_taxi_bronze_to_silver_norm.py` | Spark-приложение инкрементальной нормализации NYC Taxi: приведение имён и типов колонок, запись Parquet из `bronze/nyc-taxi-data` в `silver/nyc-taxi-data-norm`. | Обычно запускается задачей `bronze_to_silver_norm` основного DAG. Путь в контейнере: `/opt/spark/apps/nyc_taxi_bronze_to_silver_norm.py`; требуются аргументы `--input-data` и `--execution-date`. |
| `nyc_taxi_silver_norm_to_eda.py` | Очищает нормализованные данные, рассчитывает признаки поездок, обогащает их справочниками PostgreSQL и пишет в `silver/nyc-taxi-data-eda`. | Запускается задачей `silver_norm_to_eda` NYC Taxi DAG. Путь: `/opt/spark/apps/nyc_taxi_silver_norm_to_eda.py`. |
| `nyc_taxi_agg_write_to_postgre.py` | Агрегирует EDA-данные NYC Taxi и перезаписывает таблицу `nyc_taxi.nyc_taxi_agg_table` в базе `learn_base`. | Запускается задачей `agg_write_to_postgres` NYC Taxi DAG. Путь: `/opt/spark/apps/nyc_taxi_agg_write_to_postgre.py`. |
| `stream_enrich_to_postgres.py` | Spark Structured Streaming: читает `user-events` из Kafka, обогащает поток Parquet-справочниками MinIO и каждые 10 секунд пишет микробатчи в `kafka_farm.user_events` PostgreSQL. | Запуск через `spark-submit` в среде Airflow/Spark. Путь: `/opt/spark/apps/kafka_enrich/stream_enrich_to_postgres.py`; нужны Kafka, S3A/MinIO и PostgreSQL dependencies. |
| `simple_test.py` | Минимальная проверка Spark Session, создания DataFrame и агрегации. | При запущенном `airflow-scheduler`: `docker compose exec airflow-scheduler spark-submit --master spark://spark-master:7077 /opt/spark/apps/simple_test.py`. |
| Ноутбуки Jupyter | Эксперименты с Spark, Kafka, Iceberg, Redis, ML, NYC Taxi и другими источниками; также содержатся SQL и тестовые данные. | Открыть JupyterLab `http://localhost:8888` → каталог `work`. Файлы хоста находятся в `jupyter/work/`. |
| Скрипты инициализации PostgreSQL | `01-create-databases.sh` создаёт базы из `POSTGRES_MULTIPLE_DATABASES`; `02-enable-pgvector.sql` включает pgvector и создаёт тестовую таблицу в `vector_db`. | Автоматически выполняются entrypoint PostgreSQL при инициализации нового data volume. Исходники: `postgres/init/`. |

## Схема взаимосвязей

```mermaid
flowchart LR
    SRC["Публичный источник NYC Taxi"]

    subgraph WORK["Оркестрация и интерактивная работа"]
        AF["Airflow<br/>webserver + scheduler"]
        JUP["JupyterLab"]
    end

    subgraph SPARK["Кластер Spark 3.5"]
        SM["Spark Master"]
        SW1["Spark Worker 1"]
        SW2["Spark Worker 2"]
        ST["Structured Streaming"]
    end

    IO[("MinIO / S3<br/>bronze + silver")]
    PG[("PostgreSQL + pgvector<br/>airflow + learn_base + vector_db")]
    BI["Superset"]

    KP["Kafka Producer<br/>профиль manual"]
    K["Kafka KRaft"]
    KUI["Kafka UI"]

    CH[("ClickHouse")]
    MG[("MongoDB")]
    RD[("Redis")]
    ME["Mongo Express"]
    RC["Redis Commander"]

    subgraph MON["Мониторинг"]
        PE["PostgreSQL Exporter"]
        SD["StatsD Exporter"]
        NE["Node Exporter"]
        CA["cAdvisor"]
        PR["Prometheus"]
        GR["Grafana"]
    end

    SRC -->|"Parquet за выбранный год"| AF
    AF -->|"метаданные Airflow"| PG
    AF -->|"загрузка в bronze"| IO
    AF -->|"SparkSubmitOperator"| SM
    JUP -->|"PySpark / spark-submit"| SM
    JUP <-->|"SQL / DataFrame"| PG

    SM --- SW1
    SM --- SW2
    SM --- ST
    SM <-->|"S3A / Parquet"| IO
    SM -->|"JDBC: справочники и агрегаты"| PG
    BI -->|"SQL"| PG

    KP -->|"JSON в user-events"| K
    KUI -->|"просмотр и управление"| K
    K -->|"поток user-events"| ST
    IO -->|"Parquet-справочники"| ST
    ST -->|"JDBC: kafka_farm.user_events"| PG

    JUP -.->|"примеры и эксперименты"| CH
    JUP -.->|"примеры и эксперименты"| MG
    JUP -.->|"примеры и эксперименты"| RD
    SM -.->|"JDBC / connectors"| CH
    SM -.->|"JDBC / connectors"| MG
    SM -.->|"JDBC / connectors"| RD
    ME --> MG
    RC --> RD

    AF -->|"StatsD UDP/TCP"| SD
    PE -->|"опрос PostgreSQL"| PG
    PR -->|"scrape"| PE
    PR -->|"scrape"| SD
    PR -->|"scrape"| NE
    PR -->|"scrape"| CA
    PR -->|"Spark metrics"| SM
    PR -->|"cluster metrics"| IO
    GR -->|"PromQL"| PR
```

Пунктирные связи обозначают примеры и экспериментальные подключения из ноутбуков и `readme.md`. Профиль `manual` запускает генератор Kafka отдельно; закомментированные `jmx-exporter` и `tabix` в схему работающего по умолчанию контура не входят.

## Структура верхнеуровневых папок

```text
etl_pc/
├── airflow/                 # Оркестрация и пользовательский Python-код Airflow
│   ├── dags/                # DAG NYC Taxi и учебные DAG
│   ├── tasks/               # Функции задач, включая загрузку NYC Taxi
│   ├── module/              # Общие модули и коннекторы PostgreSQL
│   ├── logs/                # Логи Airflow; каталог монтируется в контейнеры
│   └── plugins/             # Каталог пользовательских плагинов Airflow
├── doca/                    # HTML-материалы и обзоры по проекту
├── images/                  # Локальные архивы Docker/Spark-образов для ускорения сборки
├── jupyter/                 # Рабочее пространство JupyterLab
│   └── work/                # Ноутбуки, SQL, тестовые данные и эксперименты
│       └── datasets/        # Общие данные; монтируются также как /shared_data
├── kafka/                   # Компоненты Kafka
│   └── producer/            # Dockerfile, Python-генератор событий и его зависимости
├── monitoring/              # Конфигурация наблюдаемости
│   ├── prometheus/          # Цели сбора метрик и параметры Prometheus
│   ├── grafana/             # Provisioning, datasource и dashboards Grafana
│   └── jmx-exporter/        # Конфигурация JMX-метрик Spark для закомментированного сервиса
├── postgres/                # Инициализация PostgreSQL
│   └── init/                # Создание баз, включение pgvector, тестовая таблица векторов
├── requirements/            # Python-зависимости образов Airflow, Jupyter и базовые пакеты
├── spark/                   # Приложения и настройки Spark
│   ├── apps/                # Batch ETL NYC Taxi, streaming и тестовое приложение
│   ├── conf/                # Spark defaults, MinIO/S3A, core-site и Prometheus-метрики
│   └── external-jars/       # Внешние JAR: S3A, Iceberg, PostgreSQL, Kafka и другие коннекторы
└── superset/                # Локальные данные Superset
    └── data/                # SQLite-база и файлы состояния Superset
```

Ключевые файлы корня: `compose.yml` — сервисы, сети, тома и порты; `Dockerfile.airflow` — образ Airflow со Spark; `Dockerfile.jupyter` — образ JupyterLab; `Dockerfile.postgres` — PostgreSQL с pgvector; `readme.md` — команды запуска, учётные данные и примеры подключений.
