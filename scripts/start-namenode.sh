#!/bin/bash
# Форматирование NameNode при первом запуске
if [ ! -d "/hadoop/dfs/name/current" ]; then
    echo "Formatting NameNode..."
    $HADOOP_HOME/bin/hdfs namenode -format -force -nonInteractive
fi

exec $HADOOP_HOME/bin/hdfs namenode