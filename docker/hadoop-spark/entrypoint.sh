#!/usr/bin/env bash
set -euo pipefail

export HDFS_NAMENODE_USER="${HDFS_NAMENODE_USER:-root}"
export HDFS_DATANODE_USER="${HDFS_DATANODE_USER:-root}"
export HDFS_SECONDARYNAMENODE_USER="${HDFS_SECONDARYNAMENODE_USER:-root}"
export YARN_RESOURCEMANAGER_USER="${YARN_RESOURCEMANAGER_USER:-root}"
export YARN_NODEMANAGER_USER="${YARN_NODEMANAGER_USER:-root}"

wait_for_port() {
  local host="$1"
  local port="$2"
  local name="$3"

  echo "Waiting for ${name} at ${host}:${port}..."
  until nc -z "$host" "$port"; do
    sleep 2
  done
}

case "${1:-}" in
  namenode)
    if [ ! -f /data/hdfs/namenode/current/VERSION ]; then
      hdfs namenode -format -force -nonInteractive
    fi
    hdfs --daemon start namenode
    tail -F "$HADOOP_HOME"/logs/*namenode*.log
    ;;

  datanode)
    wait_for_port namenode 9000 namenode
    hdfs --daemon start datanode
    tail -F "$HADOOP_HOME"/logs/*datanode*.log
    ;;

  resourcemanager)
    wait_for_port namenode 9000 namenode
    yarn --daemon start resourcemanager
    tail -F "$HADOOP_HOME"/logs/*resourcemanager*.log
    ;;

  nodemanager)
    wait_for_port resourcemanager 8032 resourcemanager
    yarn --daemon start nodemanager
    tail -F "$HADOOP_HOME"/logs/*nodemanager*.log
    ;;

  spark-job)
    wait_for_port namenode 9000 namenode
    wait_for_port datanode 9864 datanode
    wait_for_port resourcemanager 8032 resourcemanager
    wait_for_port nodemanager 8042 nodemanager
    wait_for_port kafka 9092 kafka
    wait_for_port postgres 5432 postgres

    hdfs dfs -mkdir -p /spark-checkpoints /tmp || true

    exec spark-submit \
      --master yarn \
      --deploy-mode client \
      --conf spark.yarn.jars=file:///opt/spark/jars/* \
      --conf spark.executor.instances=1 \
      --conf spark.executor.memory=1g \
      --conf spark.executor.cores=1 \
      --conf spark.driver.memory=1g \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
      /workspace/spark/jobs/kafka_to_postgres.py
    ;;

  producer)
    wait_for_port kafka 9092 kafka
    exec python3 /workspace/scripts/produce_events.py
    ;;

  *)
    exec "$@"
    ;;
esac
