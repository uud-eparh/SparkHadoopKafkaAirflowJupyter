# DataForge Stack

## English

### 🚀 Full Data Engineering Stack

This project provides a complete, containerized data engineering environment with `Apache Airflow, Spark, Hadoop HDFS, Kafka, MongoDB, Postgres, and Jupyter`. All services are orchestrated with Docker Compose.

### 📦 Included Services

| Service | Description | Port |
|---------|-------------|------|
| **Airflow** | Workflow orchestration with web UI and Code Editor plugin | 8083 |
| **Spark Master** | Distributed processing cluster manager | 8080 |
| **Spark Worker 1** | First worker node for Spark tasks | 8081 |
| **Spark Worker 2** | Second worker node for Spark tasks | 8082 |
| **HDFS NameNode** | Hadoop Distributed File System metadata manager | 9870 |
| **HDFS DataNode** | Hadoop Distributed File System storage node | - |
| **Kafka** | Distributed streaming platform (KRaft mode) | 9092 |
| **Postgres** | Relational database (Airflow metadata) | 5432 |
| **MongoDB** | NoSQL document database | 27017 |
| **Jupyter** | Interactive PySpark notebooks | 8888 |

### 📋 Prerequisites

- Docker Desktop 4.0+ (with WSL2 on Windows)
- Docker Compose v2+
- Git
- At least 8GB RAM allocated to Docker

### 🔧 Installation & Run

```bash
# Clone the repository
git clone https://github.com/your-username/dataforge-stack.git
cd dataforge-stack

# Create required directories
mkdir -p airflow/dags airflow/logs airflow/plugins jupyter/notebooks

# Start all services
docker compose up -d

# Wait 200 seconds for services to initialize
sleep 200

# Check status
docker compose ps
```

### 🌐 Access URLs
| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8083 | admin / **password from logs** |
| Spark Master | http://localhost:8080 | No auth |
| Spark Worker 1 | http://localhost:8081 | No auth |
| Spark Worker 2 | http://localhost:8082 | No auth |
| HDFS NameNode | http://localhost:9870 | No auth |
| Jupyter | http://localhost:8888 | Token from logs |
| Postgres | localhost:5432 | admin / admin123 |
| MongoDB | localhost:27017 | root / root123 |
| Kafka | localhost:9092 | No auth |

> **Important:** Airflow password is generated automatically on first run. To get it:
> ```bash
> docker compose logs airflow-api-server | grep -m1 'Password for user'
> ```
> Look for line: `Simple auth manager | Password for user 'admin': <password>`

### 🔑 Get Jupyter Token
```bash
docker compose logs jupyter | grep -m1 'token='
```
### 🧪 Test Your Stack
```bash
Spark Test (in Jupyter or via curl)
python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("spark://spark-master:7077") \
    .appName("Test") \
    .getOrCreate()

df = spark.range(10)
df.show()
spark.stop()
```

Airflow CLI Test
```bash
docker compose exec airflow-api-server airflow dags list
```
HDFS Test
```bash
docker compose exec namenode hdfs dfs -ls /
```
### 🔨 Customizing Airflow

If you need to add Python packages or plugins, modify `./airflow/requirements.txt` and rebuild:
```bash
docker compose build --no-cache
docker compose up -d
```
### 🛑 Stop & Cleanup
```bash
# Stop containers (data preserved)
docker compose down

# Stop and remove all volumes (⚠️ data loss)
docker compose down -v
```
### 📁 Project Structure
```text
.
├── docker-compose.yml          # Main compose configuration
├── .env                         # Environment variables (create from .env.example)
├── .gitignore                   # Git ignore rules
├── airflow/
│   ├── Dockerfile               # Custom Airflow image build
│   ├── requirements.txt         # Python dependencies
│   ├── dags/                    # Your DAG files
│   ├── logs/                    # Airflow logs (auto-generated)
│   └── plugins/                 # Custom Airflow plugins
├── jupyter/
│   └── notebooks/               # Jupyter notebooks
└── README.md                    # This file
```
### 💡 Tips

- Enable Airflow Configuration UI: Add environment variable `AIRFLOW__WEBSERVER__EXPOSE_CONFIG=True` to `airflow-api-server` in docker-compose.yml.

- Scale Spark Workers: Use `docker compose up -d --scale spark-worker=5` (requires `removing container_name`).

- Linux users: If you get permission errors, run `sudo chown -R $USER:$USER .` in the project directory.

## Русский

### 🚀 Полный стек для инженерии данных
Этот проект предоставляет полную контейнеризированную среду для обработки данных с `Apache Airflow, Spark, Hadoop HDFS, Kafka, MongoDB, Postgres и Jupyter`. Все сервисы оркестрируются с помощью `Docker Compose`.

### 📦 Включенные сервисы
|Сервис	|Описание	|Порт|
|-------|---------|----|
|Airflow	|Оркестрация рабочих процессов с веб-интерфейсом и плагином Code Editor	|8083
|Spark Master	|Менеджер кластера для распределенных вычислений	|8080
|Spark Worker 1	|Первый рабочий узел Spark	|8081
|Spark Worker 2	|Второй рабочий узел Spark	|8082
|HDFS NameNode	|Менеджер метаданных Hadoop Distributed File System	|9870
|HDFS DataNode	|Узел хранения Hadoop Distributed File System	|-
|Kafka	|Платформа для потоковой передачи данных (режим KRaft)	|9092
|Postgres	|Реляционная база данных (метаданные Airflow)	|5432
|MongoDB	|Документная NoSQL база данных	|27017
|Jupyter	|Интерактивные ноутбуки с PySpark	|8888

### 📋 Требования
- Docker Desktop 4.0+ (с WSL2 на Windows)
- Docker Compose v2+
- Git
- Не менее 8GB RAM выделено Docker

### 🔧 Установка и запуск
```bash
# Клонируйте репозиторий
git clone https://github.com/your-username/dataforge-stack.git
cd dataforge-stack

# Создайте необходимые папки
mkdir -p airflow/dags airflow/logs airflow/plugins jupyter/notebooks

# Запустите все сервисы
docker compose up -d

# Подождите 200 секунд для инициализации сервисов
sleep 200

# Проверьте статус
docker compose ps
```
### 🌐 Адреса доступа
|Сервис	|URL	|Учетные данные|
|-------|-----|--------------|
|Airflow	|http://localhost:8083	|admin / **пароль из логов**
|Spark Master	|http://localhost:8080	|Без авторизации
|Spark Worker 1	|http://localhost:8081	|Без авторизации
|Spark Worker 2	|http://localhost:8082	|Без авторизации
|HDFS NameNode	|http://localhost:9870	|Без авторизации
|Jupyter	|http://localhost:8888	|Токен из логов
|Postgres	|localhost:5432	|admin / admin123
|MongoDB	|localhost:27017	|root / root123
|Kafka	|localhost:9092	|Без авторизации

> **Важно:** Пароль для Airflow генерируется автоматически при первом запуске. Чтобы получить его, выполните:
> ```bash
> docker compose logs airflow-api-server | grep -m1 'Password for user'
> docker compose logs airflow | grep -m1 'Password for user'
> ```
> Или найдите строку в логах: `Simple auth manager | Password for user 'admin': <пароль>`

### 🔑 Получить токен Jupyter
```bash
docker compose logs jupyter | grep -m1 'token='
```
### 🧪 Проверка работы стека
Тест Spark (в Jupyter или через curl)
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("spark://spark-master:7077") \
    .appName("Test") \
    .getOrCreate()

df = spark.range(10)
df.show()
spark.stop()
```
Тест Airflow CLI
```bash
docker compose exec airflow-api-server airflow dags list
```
Тест HDFS
```bash
docker compose exec namenode hdfs dfs -ls /
```
### 🔨 Кастомизация Airflow
Если нужно добавить Python-пакеты или плагины, измените `./airflow/requirements.txt` и пересоберите:

```bash
docker compose build --no-cache
docker compose up -d
```
### 🛑 Остановка и очистка
```bash
# Остановка контейнеров (данные сохраняются)
docker compose down

# Остановка и удаление всех томов (⚠️ потеря данных)
docker compose down -v
```
### 📁 Структура проекта
```text
.
├── docker-compose.yml          # Основной конфиг для compose
├── .env                         # Переменные окружения (создать из .env.example)
├── .gitignore                   # Правила игнорирования для Git
├── airflow/
│   ├── Dockerfile               # Сборка кастомного образа Airflow
│   ├── requirements.txt         # Python-зависимости
│   ├── dags/                    # Ваши DAG-файлы
│   ├── logs/                    # Логи Airflow (создаются автоматически)
│   └── plugins/                 # Кастомные плагины Airflow
├── jupyter/
│   └── notebooks/               # Jupyter-ноутбуки
└── README.md                    # Этот файл
```
### 💡 Советы
- Включить интерфейс конфигурации Airflow: Добавьте переменную окружения `AIRFLOW__WEBSERVER__EXPOSE_CONFIG=True` в сервис `airflow-api-server` в docker-compose.yml.

- Масштабировать Spark Worker: Используйте `docker compose up -d --scale spark-worker=5` (требуется удалить `container_name`).

- Пользователям Linux: При ошибках прав доступа выполните `sudo chown -R $USER:$USER` . в папке проекта.

### 📝 License
MIT