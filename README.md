# Local Kafka + Spark on YARN + PostgreSQL

这个项目是在一台电脑上用 Docker Compose 搭一个本地数据处理链路：

1. `producer` 往 Kafka 的 `raw-events` topic 写入 JSON 消息。
2. `spark-job` 用 PySpark Structured Streaming 每 30 秒触发一次处理。
3. Spark 通过 YARN 申请 executor 资源。
4. 处理后的数据通过 JDBC 写入 PostgreSQL 的 `processed_events` 表。

## 系统图示

```mermaid
flowchart LR
  Producer["producer\n测试消息生产者"] -->|JSON events| Kafka["Kafka\nraw-events topic"]

  subgraph Docker["Docker Compose local environment"]
    Kafka
    Postgres["PostgreSQL\nprocessed_events"]

    subgraph Hadoop["Hadoop / YARN"]
      NameNode["HDFS NameNode"]
      DataNode["HDFS DataNode"]
      RM["YARN ResourceManager"]
      NM["YARN NodeManager"]
    end

    SparkJob["spark-job\nSpark Driver / spark-submit"]
    Executor["Spark Executor\nruns on YARN NodeManager"]
  end

  SparkJob -->|submit PySpark job| RM
  RM -->|allocate resources| NM
  NM --> Executor
  Executor -->|read stream| Kafka
  Executor -->|checkpoint| NameNode
  NameNode --- DataNode
  Executor -->|write processed rows| Postgres
```

数据流可以简化理解为：

```text
producer -> Kafka -> Spark on YARN -> PostgreSQL
```

## 1. 开发环境构筑手顺

这部分用于在本机编辑代码、让 IDE 正确解析 Python import、以及临时检查脚本语法。它不是启动 Kafka/Spark/YARN/PostgreSQL 的步骤。

1. 安装 Python 3.12。
2. 重新打开 PowerShell 或 VS Code Terminal。
3. 确认 Python 可用：

```powershell
python --version
```

推荐结果：

```text
Python 3.12.x
```

4. 安装本机开发用 Python 依赖：

```powershell
python -m pip install -r requirements.txt
```

5. 确认关键 import 可以解析：

```powershell
python -c "from kafka import KafkaProducer; import psycopg2; from pyspark.sql import SparkSession; print('python deps ok')"
```

说明：

- `requirements.txt`: 编辑 Spark job 时 IDE 需要的本机依赖。
- 容器运行时会在 Docker 镜像内安装依赖，本机 Python 依赖主要用于开发体验和临时检查。

## 2. 本地启动手顺

这部分用于在本机实际启动 Kafka、PostgreSQL、Hadoop/YARN 和 Spark job。

1. 安装 Docker Desktop for Windows。
2. 按 Docker Desktop 提示启用 WSL2 后端。
3. 在 Docker Desktop 里调整资源配置。建议至少：

```text
Memory: 6GB+
CPU: 2 cores+
Disk: 20GB+ free
```

4. 重新打开 PowerShell 或 VS Code Terminal。
5. 确认 Docker 和 Docker Compose 可用：

```powershell
docker --version
docker compose version
```

第一次启动会构建 Hadoop + Spark 镜像，并下载 Hadoop/Spark 发行包和 Spark 依赖，时间会久一点。

6. 在项目根目录启动所有常驻服务：

```powershell
docker compose up --build -d
```

7. 查看服务状态：

```powershell
docker compose ps
```

常用 Web UI：

- Kafka: 本项目没有额外配置 UI，只暴露给内部服务使用。
- HDFS NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088
- YARN NodeManager: http://localhost:8042
- PostgreSQL: `localhost:5432`，用户/密码/库都是 `app` / `app` / `appdb`

8. 发送测试消息：

```powershell
docker compose run --rm producer
```

默认发送 20 条。也可以覆盖数量和间隔：

```powershell
docker compose run --rm -e PRODUCER_COUNT=100 -e PRODUCER_INTERVAL_SECONDS=0.2 producer
```

9. 查看处理结果：

```powershell
docker compose exec postgres psql -U app -d appdb -c "SELECT * FROM processed_events ORDER BY processed_at DESC LIMIT 10;"
```

10. 查看 Spark Job 日志：

```powershell
docker compose logs -f spark-job
```

在 YARN UI 里也能看到 Spark application。

## 停止与清理

停止容器，保留数据：

```powershell
docker compose down
```

彻底清掉 Kafka、PostgreSQL、HDFS 数据：

```powershell
docker compose down -v
```

## 代码位置

- `spark/jobs/kafka_to_postgres.py`: PySpark 处理逻辑。
- `scripts/produce_events.py`: 测试消息生产者。
- `sql/init.sql`: PostgreSQL 表结构。
- `config/hadoop`: Hadoop/YARN 本地配置。
- `docker/hadoop-spark`: 本地 Hadoop + Spark 镜像。

## 当前实现说明

这里的“定期处理消息”用的是 Spark Structured Streaming 的 `processingTime` trigger，默认每 30 秒处理一次微批。相比传统 cron 式 batch，它更适合 Kafka 消息场景，也更接近生产里的实时/准实时链路。

本地版为了方便理解，Kafka、PostgreSQL、HDFS、YARN 都是单节点配置；真正上服务器后，可以把这些角色拆到多台机器或 Kubernetes/云服务上。
