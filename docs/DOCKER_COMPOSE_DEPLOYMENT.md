# 双生产环境部署说明（K8s 与 Docker Compose）

[TOC]

本说明覆盖两个独立项目：

- `NexusAi`：无状态 HTTP 推理 Worker 与 Triton。
- `NexusAi-Dispatcher`：Kafka 消费、Worker 调度、结果发布和连续 offset 提交。

Worker 不消费 Kafka，也不向 Kafka 写结果；Dispatcher 负责结果发布和输入 offset 提交。

## 1. 先确定部署边界

`docker-compose` 创建的 `nexusai-runtime` 网络和 Docker 内置 DNS **只在一台服务器内有效**。

因此应按部署范围选择服务发现方式：

| 场景 | Worker 发现方式 | 是否需要注册接口 |
|---|---|---|
| 单机测试或一台服务器上的 Worker | Docker 网络别名 `nexusai-worker` | 不需要 |
| K8s 正式环境 | Headless Service DNS，只返回 Ready Worker Pod | 不需要 |
| 独立内网 IP 的多台 Compose 服务器 | `WORKER_ENDPOINTS` 静态 Worker 地址列表 | 不需要 |

不要在 7 台机器上各自执行 `docker network create nexusai-runtime` 后期待 Dispatcher 发现全部 Worker；这会产生 7 个彼此隔离的本地网络。当前 Dispatcher 没有 `/register` 或心跳注册；未设置 `WORKER_ENDPOINTS` 时，它每 `WORKER_DISCOVERY_INTERVAL` 秒解析 `WORKER_SERVICE_HOST`，把 DNS 返回的每个 IP 当作 `http://IP:WORKER_SERVICE_PORT`。

K8s 使用 `WORKER_SERVICE_HOST`；独立多服务器 Compose 使用 `WORKER_ENDPOINTS`。无论地址来自 DNS 还是静态列表，Dispatcher 都按本地 `in_flight / WORKER_CAPACITY_WEIGHT` 最小值选择 Worker；并列时轮询，达到 Worker 上报最大并发的节点不再接收新请求。

```text
Dispatcher
    |
    | DNS: 环境对应的 Worker Service 名称
    v
Ready Worker IP:8080 列表
    |- Worker 1
    |- Worker 2
    |- ...
    `- Worker 28（服务器 G）
```

Worker 不需要向 Dispatcher 注册：K8s 由服务发现自动更新 Endpoint；独立 Compose 由运维更新两个 Dispatcher 的 `WORKER_ENDPOINTS` 后滚动重启。

## 2. 单机 Docker Compose 启动

以下方式适用于开发、压测或所有 Worker 位于同一台服务器的情况。

### 2.1 创建共享网络

只需首次执行一次：

```bash
docker network create nexusai-runtime
```

### 2.2 配置 Worker 项目

进入 `NexusAi` 项目，在未提交的 `.env` 中设置 Secret 和推理依赖。不要把真实密码、对象存储密钥或 Token 提交到仓库。

```dotenv
# Dispatcher 与所有 Worker 必须完全一致
WORKER_AUTH_TOKEN=replace-with-a-long-random-secret

# 本次 28 Worker、Topic 总吞吐约 110 条/秒的实测建议值
WORKER_MAX_CONCURRENT=8
WORKER_CAPACITY_WEIGHT_1=1.0
WORKER_CAPACITY_WEIGHT_2=1.0
WORKER_CAPACITY_WEIGHT_3=1.0
WORKER_CAPACITY_WEIGHT_4=1.0
WORKER_DRAIN_DELAY=5
WORKER_SHUTDOWN_TIMEOUT=90

# 由部署环境提供；以下均为占位示例
EOS_ACCESS_KEY=replace-with-secret
EOS_SECRET_KEY=replace-with-secret
```

推理服务使用 Compose 文件中每个 Worker 对应的 Triton 地址；Milvus、VLM、Reranker、EOS 等依赖地址由 `NexusAi/docker-compose.yml` 的 `x-inference-env` 设置。生产环境应通过 `.env`、Docker Secret 或部署平台 Secret 覆盖这些值。

启动 4 组 Triton + Worker：

```bash
cd /path/to/NexusAi
docker-compose config
docker-compose up -d --build
docker-compose ps
```

检查 Worker readiness：

```bash
docker-compose exec nexusai-worker1 python -c \
  "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/ready').read().decode())"
```

当前 Compose 文件为 1 个 Triton GPU 对应 1 个 Worker 的显式定义；不要用 `--scale` 在不调整 GPU/Triton 配对的情况下扩容。

### 2.3 配置 Dispatcher 项目

进入 `NexusAi-Dispatcher` 项目，复制 `.env.example` 为未提交的 `.env`，并填入真实值：

```bash
cd /path/to/NexusAi-Dispatcher
cp .env.example .env
```

单机 Compose 的关键设置：

```dotenv
# Kafka
KAFKA_BOOTSTRAP=broker-1:9092,broker-2:9092
KAFKA_USERNAME=replace-with-secret
KAFKA_PASSWORD=replace-with-secret
KAFKA_INPUT_TOPIC=model_analyse
KAFKA_RESULT_TOPIC=model_analyse_result
KAFKA_CONSUMER_GROUP=nexusai-dispatcher-production

# 单机 Docker DNS；解析同一网络中所有 Worker 容器 IP
WORKER_SERVICE_HOST=nexusai-worker
WORKER_SERVICE_PORT=8080
WORKER_DISCOVERY_INTERVAL=3

# 必须与 NexusAi Worker 的值相同
WORKER_AUTH_TOKEN=replace-with-the-same-long-random-secret

# Kafka 背压。当前 2 个 Dispatcher 的单实例值。
DISPATCHER_MAX_IN_FLIGHT=224
DISPATCHER_LOW_WATERMARK=180

# 调度与熔断
DISPATCHER_WORKER_TIMEOUT=120
DISPATCHER_WORKER_RETRIES=5
DISPATCHER_WORKER_RETRY_BACKOFF=0.2
DISPATCHER_CIRCUIT_FAILURES=3
DISPATCHER_CIRCUIT_COOLDOWN=30
DISPATCHER_RETRY_BACKOFF=2

# 每分钟 Worker 调用统计
WORKER_METRICS_DIR=/app/data/worker-metrics
WORKER_METRICS_ENABLED=true
WORKER_METRICS_RETENTION_DAYS=3
```

启动两个 Active-Active Dispatcher：

```bash
docker-compose config
docker-compose up -d --build
docker-compose ps
docker-compose logs -f dispatcher1 dispatcher2
```

两个 Dispatcher 必须使用同一个 `KAFKA_CONSUMER_GROUP`。Kafka 会自动分配分区；40 个分区、2 个 Dispatcher 时通常各处理 20 个分区。

## 3. 环境变量速查

### Dispatcher

| 变量 | 是否必填 | 建议值/示例 | 作用 |
|---|---|---|---|
| `KAFKA_BOOTSTRAP` | 是 | `broker:9092` | Kafka Broker 地址 |
| `KAFKA_USERNAME`、`KAFKA_PASSWORD` | 按 Kafka 配置 | Secret | SASL 用户名和密码 |
| `KAFKA_INPUT_TOPIC` | 是 | `model_analyse` | 输入 Topic |
| `KAFKA_RESULT_TOPIC` | 是 | `model_analyse_result` | 结果 Topic |
| `KAFKA_CONSUMER_GROUP` | 是 | 固定生产组名 | 两个 Dispatcher 必须相同 |
| `WORKER_SERVICE_HOST` | 是（未使用静态列表时） | 单机：`nexusai-worker`；K8s：Headless Service FQDN；Swarm：`tasks.nexusai-worker` | Worker DNS 名称 |
| `WORKER_SERVICE_PORT` | 是 | `8080` | Worker HTTP 端口 |
| `WORKER_ENDPOINTS` | 否 | `http://worker-host-01.internal:8081,http://worker-host-01.internal:8082` | 独立 Compose 的 Worker 地址列表；非空时优先于 DNS，地址必须是带端口的根 URL |
| `WORKER_AUTH_TOKEN` | 是 | Secret | Worker Bearer Token；必须与 Worker 一致 |
| `WORKER_DISCOVERY_INTERVAL` | 否 | `3` | DNS 刷新周期，单位秒 |
| `DISPATCHER_MAX_IN_FLIGHT` | 否 | `224` | 单 Dispatcher 高水位；达到后暂停 Kafka 分区 |
| `DISPATCHER_LOW_WATERMARK` | 否 | `180` | 在途任务降到该值后恢复消费 |
| `DISPATCHER_WORKER_TIMEOUT` | 否 | `120` | 一次完整推理请求超时，单位秒 |
| `DISPATCHER_WORKER_RETRIES` | 否 | `5` | 一轮请求尝试不同 Worker 的最大次数 |
| `DISPATCHER_CIRCUIT_FAILURES` | 否 | `3` | 网络异常或普通 5xx 连续失败多少次后熔断 |
| `DISPATCHER_CIRCUIT_COOLDOWN` | 否 | `30` | 熔断冷却时间，单位秒 |
| `WORKER_METRICS_RETENTION_DAYS` | 否 | `3` | 每日 CSV 统计保留天数 |
| `WORKER_METRICS_ENABLED` | 否 | `true` | 是否写入 Worker 调用 CSV；`false` 时不创建或更新 CSV |

### Worker

| 变量 | 是否必填 | 建议值/示例 | 作用 |
|---|---|---|---|
| `WORKER_AUTH_TOKEN` | 是 | Secret | 校验 Dispatcher 请求；所有 Dispatcher 使用同一值 |
| `WORKER_MAX_CONCURRENT` | 是 | `8` | 单 Worker 同时处理的最大请求数 |
| `WORKER_CAPACITY_WEIGHT_1` 至 `_4` | 是 | `1.0` | 本机 4 个 Worker 的相对容量权重；容器内统一映射为 `WORKER_CAPACITY_WEIGHT` |
| `WORKER_DRAIN_DELAY` | 否 | `5` | 收到 SIGTERM 后等待服务发现传播的秒数 |
| `WORKER_SHUTDOWN_TIMEOUT` | 否 | `90` | 等待在途推理完成的最长秒数 |
| `TRITON_SERVER`、`TRITON_SERVER_VLM` | 是 | 对应 Triton `host:8001` | 每个 Worker 的推理后端 |
| `TRITON_SERVER_SAM3` | 按模型配置 | 对应 SAM3 服务 | SAM3 推理地址 |
| `EOS_ACCESS_KEY`、`EOS_SECRET_KEY` | 按 EOS 使用 | Secret | EOS 对象存储凭据 |
| `MILVUS_CLIENT`、`VLLM_BASE_URL`、`RERANKER_URL` | 按能力启用 | 内部服务地址 | 向量检索和大模型依赖 |
| `MODEL_TIMEOUT`、`VLM_TIMEOUT`、`VECTOR_TIMEOUT` | 否 | `5` | 各推理阶段超时，单位秒 |

`WORKER_MAX_CONCURRENT=8` 的依据：在 4 Worker、16 条/秒、5 分钟测试中，平均端到端耗时 1.435 秒、P95 1.689 秒、最大 1.903 秒、429 为 0。按 28 Worker、Topic 总写入约 110 条/秒估算，每个 Worker 平均接收约 3.93 条/秒；8 个并发槽位可提供余量。不同 GPU、模型、EOS 下载性能或图片尺寸改变后，应重新压测。现有 `k8s/headless-dispatcher.yaml` 示例仍配置为 `16`，正式切换前应按目标模型压测结果统一该值。

容量权重以同一模型、图片集和并发条件下的稳定吞吐量计算：`该 GPU 每秒完成数 / T4 每秒完成数`。例如 T4 为 `1.0`，某 GPU 稳定吞吐是 T4 的 1.8 倍，则对应 Worker 配置 `1.8`。不要直接使用显存大小或理论算力换算；新增 GPU 型号应先压测，再逐台滚动更新 Worker。

## 4. 正式环境 A：K8s 集群

K8s 环境使用 Headless Service 发现 Worker。Service 只选择 Ready 的 Worker Pod，Dispatcher 不需要注册接口。

```dotenv
WORKER_SERVICE_HOST=nexusai-worker.<namespace>.svc.cluster.local
WORKER_SERVICE_PORT=8080
WORKER_DISCOVERY_INTERVAL=3
```

扩容、缩容或滚动重启时，K8s readiness 和 EndpointSlice 会自动更新地址；Dispatcher 在 DNS 刷新周期内看到新增或移除的 Pod。K8s 的详细部署入口见 `docs/DEPLOYMENT.md` 和 `k8s/headless-dispatcher.yaml`。

## 5. 正式环境 B：独立内网 IP 的多台 Docker Compose 服务器

### 使用 `WORKER_ENDPOINTS`

独立 Compose 没有跨主机容器服务发现能力。为两个 Dispatcher 配置相同的静态 Worker 地址列表：

```dotenv
WORKER_ENDPOINTS=http://worker-host-01.internal:8081,http://worker-host-01.internal:8082,http://worker-host-01.internal:8083,http://worker-host-01.internal:8084,http://worker-host-02.internal:8081,...
```

每个条目必须是无路径、带端口的 Worker 根 URL。配置非空时，Dispatcher 不再解析 `WORKER_SERVICE_HOST`；每个 URL 都是一个独立的最少连接调度、熔断和重试对象。

一台服务器有 4 个 Worker 时，普通 Docker `ports` 可映射为 `8081`、`8082`、`8083`、`8084`；7 台服务器共 28 个 Worker 就写入 28 个 URL。两个 Dispatcher 必须使用完全相同的列表。

仓库提供了可直接复用的多机覆盖文件：

```bash
# 每一台 Worker 服务器的 NexusAi 目录
docker-compose -f docker-compose.yml -f docker-compose.multihost.yml up -d

# Dispatcher 所在服务器的 NexusAi-Dispatcher 目录
docker-compose -f docker-compose.yml -f docker-compose.multihost.yml up -d
```

Worker 覆盖文件将本机 4 个 Worker 分别暴露为 `8081` 到 `8084`；Dispatcher 覆盖文件只创建本机 Docker 网络，真正的跨主机访问完全由 `WORKER_ENDPOINTS` 处理。将 `.env.example` 的 28 个地址模板替换为实际内网 IP 或 DNS，并在两个 Dispatcher 使用相同的 `.env`。`--no-build` 强制使用本机已有镜像；仅首次安装或镜像升级时才单独执行 `docker-compose build`。防火墙只允许 Dispatcher 服务器访问每台 Worker 的 `8081-8084` 端口。

`WORKER_ENDPOINTS` 是启动时读取的固定列表：增删 Worker 后需要修改 Dispatcher 环境变量并重启 Dispatcher；Worker 自己不向 Dispatcher 注册。仅配置 7 个服务器 IP、但不提供 Worker 级别的端口或 IP，无法准确调度到 28 个 Worker。

## 6. 两种正式环境的扩缩容与重启

### Worker 缩容

一次只缩容一个 Worker：

```text
SIGTERM
  -> /ready 变为不可用
  -> 等待 5 秒传播
  -> 等待在途推理完成（最长 90 秒）
  -> 退出
```

实测单 Worker 优雅下线时，两个 Dispatcher 未发生 Kafka rebalance，2,880 条压测消息全部返回，最终输入 lag 为 0。Worker 缩容可能增加少量尾延迟，但不会导致其他 Worker 或 Dispatcher 重启。

### 不要同时重启所有 Worker

4 Worker 同时重启的测试中，所有消息最终返回且 lag 为 0，但由于无 Worker 窗口、熔断冷却和积压追赶，P95 达到约 61 秒、最大约 118 秒。

生产中使用滚动更新：

- K8s：一次仅摘除一个 Worker Pod，等待 Ready Endpoint 移除后再处理下一个。
- 独立 Compose + `WORKER_ENDPOINTS`：先从两个 Dispatcher 的列表移除该 Worker，再滚动重启两个 Dispatcher，最后停止 Worker 容器。
- 保持冗余容量；不要在峰值流量时执行全量 Worker 重启。

## 7. 运行检查

```bash
# 查看两个 Dispatcher 的分区分配和 Worker 调度日志
docker-compose logs --tail=200 dispatcher1 dispatcher2

# 查看 Worker readiness
docker-compose ps

# 验证 Compose 配置已解析
docker-compose config

# 查看每天的 Worker 调用统计
find data/worker-metrics -name 'worker_calls_*.csv' -print
```

结果 Topic 消费者必须按 `taskId=topic:partition:offset` 去重。系统是至少一次语义：结果已写 Kafka、但输入 offset 尚未提交时发生 Dispatcher 崩溃，该任务会被重新处理或重新发布结果。

## 8. Dispatcher：拉取代码、构建镜像与滚动更新

本节适用于独立 Compose 服务器上的两个 Dispatcher。生产多机环境必须同时加载基础 Compose 文件和多机覆盖文件；只加载 `docker-compose.multihost.yml` 不包含服务定义，不能单独使用。

以下命令使用 Docker Compose v2 的 `docker-compose`。若服务器安装的是旧命令，将命令中的 `docker-compose` 替换为 `docker-compose` 即可。

### 8.1 首次准备

在 Dispatcher 服务器克隆代码，并创建只保存在服务器上的 `.env`：

```bash
git clone <仓库地址> /ai/chen/code/kafka
cd /ai/chen/code/kafka
git switch codex/dispatcher-worker-decoupling
cp .env.example .env
```

在 `.env` 填写 Kafka、`WORKER_ENDPOINTS` 和 `WORKER_AUTH_TOKEN` 等生产值。`.env` 含 Secret，不要提交到仓库；两个 Dispatcher 必须使用同一份配置。

确认 Compose 合并后能解析出两个服务：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  config --services
```

预期输出包含：

```text
dispatcher1
dispatcher2
```

### 8.2 拉取已发布代码

执行前先检查本机是否有未提交的受 Git 管理文件。`.env` 通常被忽略，不会出现在这里。

```bash
cd /ai/chen/code/kafka
git status --short
git switch codex/dispatcher-worker-decoupling
git pull --ff-only origin codex/dispatcher-worker-decoupling
git log -1 --oneline
```

若 `git status --short` 显示需要保留的受 Git 管理改动，先处理这些改动再拉取；不要用 `git reset --hard` 覆盖生产配置。

### 8.3 只构建镜像，不启动或重启容器

下列命令只会按当前 Compose 的 `build` 与 `image` 配置生成新镜像；正在运行的 Dispatcher 不会被停止，也不会自动切换到新镜像。

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  build dispatcher1 dispatcher2
```

构建后可查看 Compose 使用的镜像：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  images
```

### 8.4 使新镜像滚动生效

不要使用 `docker restart`：它只会重启旧容器，不能切换到刚构建的新镜像。一次只重建一个 Dispatcher，另一个会继续消费 Kafka。

先重建 `dispatcher1`：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  up -d --no-deps --force-recreate dispatcher1

docker logs --tail 100 nexusai-dispatcher1
```

确认日志出现 Kafka 分区分配以及 `NexusAi Dispatcher started` 后，再重建 `dispatcher2`：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  up -d --no-deps --force-recreate dispatcher2

docker logs --tail 100 nexusai-dispatcher2
```

两个实例使用同一个 Consumer Group，单实例重建会触发短暂 Kafka rebalance。尚未提交 offset 的消息会重新消费，不会因此丢失。

### 8.5 更新后检查

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  ps

docker logs --tail 200 nexusai-dispatcher1
docker logs --tail 200 nexusai-dispatcher2
```

若本次版本包含并列 Worker 的轮询调度，可在容器内确认运行时代码：

```bash
docker exec nexusai-dispatcher1 python -c \
  "from dispatcher.worker_pool import WorkerPool; import inspect; print(inspect.getsource(WorkerPool.reserve))"
```

输出应包含 `lowest`、`tied` 和 `_tie_cursor`；这表示 Dispatcher 先选最少 in-flight Worker，并在并列时轮流选择。

### 8.6 nexusai和triton重启

先优雅停止 Worker，让在途请求完成：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  stop nexusai-worker1
```

重建 Triton：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  up -d --no-deps --force-recreate triton-server1
```

等待 Triton 完成模型加载并变为 `healthy`：

```bash
docker inspect -f '{{.State.Health.Status}}' triton-server1
```

确认输出 `healthy` 后，启动新 Worker：

```bash
docker-compose --env-file .env \
  -f docker-compose.yml \
  -f docker-compose.multihost.yml \
  up -d --no-deps --force-recreate nexusai-worker1
```

确认：

```bash
docker exec nexusai-worker1 python -c \
  "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/ready', timeout=3).read().decode())"
```

返回 `{"status": "ready"}` 后，才处理下一组 `worker2 + triton2`，再到 `3`、`4`。7 台服务器同样全局一次只处理一组。

自动重启脚本：

[rolling_restart_worker_pairs.sh](.\scripts\rolling_restart_worker_pairs.sh)

[rolling-restart.conf.example](.\scripts\rolling-restart.conf.example)

```bash
cp scripts/rolling-restart.conf.example scripts/rolling-restart.conf
```

在 `rolling-restart.conf` 配置：

```bash
SERVERS=(服务器IP1 服务器IP2 ...)
RESTART_PAIRS=(1 2 3 4)
```

先测试，不会连接 SSH、不会重启：

```bash
bash scripts/rolling_restart_worker_pairs.sh \
  --config scripts/rolling-restart.conf \
  --dry-run
```

正式执行：

```bash
bash scripts/rolling_restart_worker_pairs.sh \
  --config scripts/rolling-restart.conf
```

每组顺序固定为：`Worker 摘流停止 → Triton 重建并等待 healthy → Worker 启动并等待 ready`。任一组失败会停止后续重启；全局一次只处理一个 GPU 服务组。配置文件已加入 `.gitignore`，不会误提交内网 IP 或认证信息。
