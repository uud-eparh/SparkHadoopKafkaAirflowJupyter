#!/bin/bash
if [ -z "$SPARK_MASTER_URL" ]; then
    export SPARK_MASTER_URL=spark://spark-master:7077
fi

exec $SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
    --webui-port 8081 \
    $SPARK_MASTER_URL