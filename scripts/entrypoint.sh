#!/bin/bash
set -e

# Проверка, что мы запускаем определенный режим
if [ -z "$SERVICE_MODE" ]; then
    echo "ERROR: SERVICE_MODE environment variable is not set"
    echo "Available modes: spark-master, spark-worker, namenode, datanode"
    exit 1
fi

echo "Starting service in mode: $SERVICE_MODE"

# Запуск соответствующего сервиса
case "$SERVICE_MODE" in
    spark-master)
        exec /scripts/start-spark-master.sh
        ;;
    spark-worker)
        exec /scripts/start-spark-worker.sh
        ;;
    namenode)
        exec /scripts/start-namenode.sh
        ;;
    datanode)
        exec /scripts/start-datanode.sh
        ;;
    *)
        echo "Unknown mode: $SERVICE_MODE"
        exit 1
        ;;
esac