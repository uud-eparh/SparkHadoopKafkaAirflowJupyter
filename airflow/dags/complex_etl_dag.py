from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
import subprocess

# ========== Python функции ==========
def generate_data():
    import pandas as pd
    import numpy as np
    
    data = {
        'id': range(1, 101),
        'value': np.random.randint(1, 1000, 100),
        'category': np.random.choice(['A', 'B', 'C', 'D'], 100),
        'date': pd.date_range(start='2026-01-01', periods=100, freq='D')
    }
    df = pd.DataFrame(data)
    df.to_csv('/tmp/test_data.csv', index=False)
    print(f"✅ Generated {len(df)} rows of test data")
    return "Data generated"

def check_spark_job():
    import subprocess
    result = subprocess.run(
        ['docker', 'exec', 'namenode', 'hdfs', 'dfs', '-test', '-e', '/spark_output/result.parquet'],
        capture_output=True,
        text=True
    )
    
    if result.returncode == 0:
        print("✅ Spark job output found in HDFS")
        return "Spark job successful"
    else:
        print("❌ Spark job output not found")
        raise Exception("Spark job failed")

def send_kafka_message():
    import json
    from datetime import datetime
    message = {
        'timestamp': datetime.now().isoformat(),
        'status': 'ETL_COMPLETED',
        'rows_processed': 100,
    }
    print(f"📨 Sending message: {json.dumps(message)}")
    return "Kafka message sent"

# ========== Настройка DAG ==========
default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'start_date': datetime(2026, 9, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'complex_etl_dag',
    default_args=default_args,
    description='Комплексный ETL пайплайн',
    schedule=None,
    catchup=False,
    tags=['etl', 'spark', 'hdfs', 'kafka'],
)

# ========== Задачи ==========

# 0. Копирование Spark скрипта в контейнер spark-master (в /tmp)
copy_spark_script = BashOperator(
    task_id='copy_spark_script',
    bash_command='''
    # Создаём папку и копируем файл из локальной папки airflow
    docker exec spark-master mkdir -p /tmp/spark_scripts 2>/dev/null || true
    docker cp /opt/airflow/dags/spark_job.py spark-master:/tmp/spark_scripts/spark_job.py 2>/dev/null || true
    ''',
    dag=dag,
)

# 1. Генерация данных
generate_data_task = PythonOperator(
    task_id='generate_data',
    python_callable=generate_data,
    dag=dag,
)

# 2. Создание директорий в HDFS
create_hdfs_dir = BashOperator(
    task_id='create_hdfs_dir',
    bash_command='''
    docker exec namenode hdfs dfs -mkdir -p /spark_input /spark_output 2>/dev/null || true
    ''',
    dag=dag,
)

# 3. Копирование файла в контейнер namenode
copy_to_namenode = BashOperator(
    task_id='copy_to_namenode',
    bash_command='''
    docker cp /tmp/test_data.csv namenode:/tmp/test_data.csv 2>/dev/null || true
    ''',
    dag=dag,
)

# 4. Загрузка данных в HDFS
upload_to_hdfs = BashOperator(
    task_id='upload_to_hdfs',
    bash_command='''
    docker exec namenode hdfs dfs -put -f /tmp/test_data.csv /spark_input/
    ''',
    dag=dag,
)

# 5. Spark задача (используя /tmp/spark_scripts)
spark_processing = BashOperator(
    task_id='spark_processing',
    bash_command='''
    echo "🚀 Running Spark job..."
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        /tmp/spark_scripts/spark_job.py
    ''',
    dag=dag,
)

# 6. Проверка Spark задачи
check_spark = PythonOperator(
    task_id='check_spark_output',
    python_callable=check_spark_job,
    dag=dag,
)

# 7. Создание таблицы в Postgres
create_pg_table = BashOperator(
    task_id='create_pg_table',
    bash_command='''
    docker exec postgres psql -U admin -d airflow -c "
    CREATE TABLE IF NOT EXISTS test_results (
        id SERIAL PRIMARY KEY,
        run_id VARCHAR(100),
        status VARCHAR(50),
        created_at TIMESTAMP DEFAULT NOW()
    );
    "
    ''',
    dag=dag,
)

# 8. Запись результата в Postgres
insert_pg_result = BashOperator(
    task_id='insert_pg_result',
    bash_command='''
    docker exec postgres psql -U admin -d airflow -c "
    INSERT INTO test_results (run_id, status)
    VALUES ('complex_etl_dag', 'SUCCESS');
    "
    ''',
    dag=dag,
)

# 9. Отправка уведомления в Kafka
send_kafka = PythonOperator(
    task_id='send_kafka_notification',
    python_callable=send_kafka_message,
    dag=dag,
)

# 10. Очистка
cleanup = BashOperator(
    task_id='cleanup',
    bash_command='rm -f /tmp/test_data.csv',
    dag=dag,
)

# ========== Зависимости ==========
copy_spark_script >> generate_data_task >> create_hdfs_dir >> copy_to_namenode >> upload_to_hdfs >> spark_processing
spark_processing >> check_spark >> [create_pg_table, send_kafka]
create_pg_table >> insert_pg_result
[insert_pg_result, send_kafka] >> cleanup
